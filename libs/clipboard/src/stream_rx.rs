//! Platform-independent receiver for push clipboard file streams.
//!
//! Bounds in-flight data to `STREAM_MAX_IN_FLIGHT_BYTES` and acknowledges consumed bytes
//! in batches of at least `STREAM_BLOCK_SIZE`.

use crate::{
    stream_tx::{STREAM_BLOCK_SIZE, STREAM_MAX_IN_FLIGHT_BYTES},
    ClipboardFile, CliprdrError,
};
use base::fs::decode_block_payload;
use hbb_common::lazy_static;
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc, Condvar, Mutex,
    },
    time::{Duration, Instant},
};

const CV_POLL_INTERVAL: Duration = Duration::from_millis(50);
const STREAM_ACK_THRESHOLD_BYTES: u64 = STREAM_BLOCK_SIZE as u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RxError {
    Stopped,
    Timeout,
    Failed,
    FallbackPull,
}

struct RxBlock {
    list_index: u32,
    offset: u64,
    raw_len: u32,
    data: Vec<u8>,
    compressed: bool,
    decoded: Option<Vec<u8>>,
    consumed: usize,
}

#[derive(Default)]
struct ConnRxState {
    active: bool,
    clip_data_id: i32,
    stream_id: u32,
    next_expected_index: u32,
    next_expected_offset: u64,
    cur_file_size: u64,
    queue: VecDeque<RxBlock>,
    buffered_raw_bytes: u64,
    unacked_consumed_bytes: u64,
    received_any: bool,
    done: Option<String>, // error message (empty on clean end-of-list)
    fallback_pull: bool,
}

impl ConnRxState {
    fn reset_push(&mut self) {
        self.active = false;
        self.queue.clear();
        self.buffered_raw_bytes = 0;
        self.unacked_consumed_bytes = 0;
        self.received_any = false;
        self.done = None;
        self.fallback_pull = false;
    }

    fn take_ack(&mut self) -> Option<ClipboardFile> {
        if self.active
            && self.done.is_none()
            && self.unacked_consumed_bytes >= STREAM_ACK_THRESHOLD_BYTES
        {
            let consumed_bytes = self.unacked_consumed_bytes.min(u32::MAX as u64) as u32;
            self.unacked_consumed_bytes -= consumed_bytes as u64;
            Some(ClipboardFile::StreamAck {
                stream_id: self.stream_id,
                consumed_bytes,
            })
        } else {
            None
        }
    }

    fn has_or_expects(&self, clip_data_id: i32, list_index: u32, offset: u64) -> bool {
        if !self.active || self.clip_data_id != clip_data_id {
            return false;
        }
        if self.queue.iter().any(|b| {
            b.list_index == list_index
                && offset >= b.offset + b.consumed as u64
                && offset < b.offset + b.raw_len as u64
        }) {
            return true;
        }
        if self.next_expected_index == list_index && self.next_expected_offset == offset {
            return true;
        }
        // Allow advancing straight to the next file if the current file reached EOF
        // or the next file's first block has already been buffered.
        if self.done.is_none()
            && list_index > self.next_expected_index
            && offset == 0
            && (self.next_expected_offset >= self.cur_file_size
                || self
                    .queue
                    .iter()
                    .any(|b| b.list_index == list_index && b.offset == 0))
        {
            return true;
        }
        false
    }
}

/// Resets the current push stream and tells the sender to stop.
fn abort_push(
    entry: &Arc<(Mutex<ConnRxState>, Condvar)>,
    emit: &dyn Fn(ClipboardFile) -> Result<(), CliprdrError>,
    err: RxError,
) -> RxError {
    let sid = {
        let mut st = entry.0.lock().unwrap();
        let sid = st.active.then_some(st.stream_id);
        st.reset_push();
        sid
    };
    if let Some(stream_id) = sid {
        let _ = emit(ClipboardFile::StreamCancel { stream_id });
    }
    err
}

pub struct ClipStreamReceiver {
    conns: Mutex<HashMap<i32, Arc<(Mutex<ConnRxState>, Condvar)>>>,
    next_stream_id: AtomicU32,
}

impl Default for ClipStreamReceiver {
    fn default() -> Self {
        Self::new()
    }
}

impl ClipStreamReceiver {
    pub fn new() -> Self {
        Self {
            conns: Mutex::new(HashMap::new()),
            next_stream_id: AtomicU32::new(1),
        }
    }

    fn alloc_stream_id(&self) -> u32 {
        loop {
            let id = self.next_stream_id.fetch_add(1, Ordering::Relaxed);
            if id != 0 {
                return id;
            }
        }
    }

    fn get_or_create_conn(&self, conn_id: i32) -> Arc<(Mutex<ConnRxState>, Condvar)> {
        let mut map = self.conns.lock().unwrap();
        map.entry(conn_id)
            .or_insert_with(|| Arc::new((Mutex::new(ConnRxState::default()), Condvar::new())))
            .clone()
    }

    fn get_conn(&self, conn_id: i32) -> Option<Arc<(Mutex<ConnRxState>, Condvar)>> {
        self.conns.lock().unwrap().get(&conn_id).cloned()
    }

    #[allow(clippy::too_many_arguments)]
    pub fn read(
        &self,
        conn_id: i32,
        clip_data_id: i32,
        list_index: u32,
        offset: u64,
        file_size: u64,
        dst: &mut [u8],
        timeout: Duration,
        is_stopped: &dyn Fn() -> bool,
        emit: &dyn Fn(ClipboardFile) -> Result<(), CliprdrError>,
    ) -> Result<usize, RxError> {
        if dst.is_empty() || offset >= file_size {
            return Ok(0);
        }

        let entry = self.get_or_create_conn(conn_id);
        let mut cancel_old: Option<u32> = None;
        let mut start_msg: Option<ClipboardFile> = None;
        let mut drain_ack: Option<ClipboardFile> = None;
        {
            let mut st = entry.0.lock().unwrap();
            if st.has_or_expects(clip_data_id, list_index, offset) {
                st.cur_file_size = file_size;
                // Drain any earlier buffered blocks if consumer jumped forward to a prefetched file.
                while let Some(front) = st.queue.front() {
                    if front.list_index < list_index
                        || (front.list_index == list_index
                            && front.raw_len > 0
                            && front.offset + front.raw_len as u64 <= offset)
                    {
                        let popped = st.queue.pop_front().unwrap();
                        let raw = popped.raw_len as u64;
                        st.buffered_raw_bytes = st.buffered_raw_bytes.saturating_sub(raw);
                        st.unacked_consumed_bytes = st.unacked_consumed_bytes.saturating_add(raw);
                    } else {
                        break;
                    }
                }
                drain_ack = st.take_ack();
            } else {
                if st.active && st.stream_id != 0 {
                    cancel_old = Some(st.stream_id);
                }
                st.reset_push();
                let stream_id = self.alloc_stream_id();
                st.active = true;
                st.clip_data_id = clip_data_id;
                st.stream_id = stream_id;
                st.next_expected_index = list_index;
                st.next_expected_offset = offset;
                st.cur_file_size = file_size;
                start_msg = Some(ClipboardFile::StreamStart {
                    stream_id,
                    list_index,
                    offset,
                    clip_data_id,
                    max_in_flight: STREAM_MAX_IN_FLIGHT_BYTES,
                });
            }
        }

        if let Some(old_id) = cancel_old {
            let _ = emit(ClipboardFile::StreamCancel { stream_id: old_id });
        }
        if let Some(ack) = drain_ack {
            let _ = emit(ack);
        }
        let my_sid = entry.0.lock().unwrap().stream_id;
        if let Some(msg) = start_msg {
            if emit(msg).is_err() {
                let mut st = entry.0.lock().unwrap();
                if st.stream_id == my_sid {
                    st.reset_push();
                }
                return Err(RxError::Failed);
            }
        }

        let mut total = 0usize;
        let mut cur_offset = offset;

        while total < dst.len() && cur_offset < file_size {
            let mut st = entry.0.lock().unwrap();
            let wait_start = Instant::now();
            loop {
                if is_stopped() {
                    drop(st);
                    return Err(abort_push(&entry, emit, RxError::Stopped));
                }
                if st.fallback_pull {
                    st.reset_push();
                    return Err(RxError::FallbackPull);
                }
                // Disconnect (cancel_conn) clears `active` and wakes this condvar so the OS
                // copy dialog (Explorer IStream / FUSE / Finder) fails cleanly and
                // immediately instead of hanging until the 30 s response timeout. A different
                // stream_id means another reader preempted us; never touch the new stream.
                if !st.active || st.stream_id != my_sid {
                    return Err(RxError::Failed);
                }
                if !st.queue.is_empty() {
                    break;
                }
                if let Some(err) = st.done.take() {
                    let sid = st.stream_id;
                    let sender_failed = !err.is_empty();
                    if sender_failed {
                        hbb_common::log::warn!(
                            "clipboard stream {} (index {}) failed: {}",
                            sid,
                            list_index,
                            err
                        );
                    }
                    st.reset_push();
                    drop(st);
                    if sender_failed {
                        let _ = emit(ClipboardFile::StreamCancel { stream_id: sid });
                    }
                    return Err(RxError::Failed);
                }
                if wait_start.elapsed() >= timeout {
                    drop(st);
                    return Err(abort_push(&entry, emit, RxError::Timeout));
                }
                let (guard, _) = entry.1.wait_timeout(st, CV_POLL_INTERVAL).unwrap();
                st = guard;
            }

            let front_idx = st.queue.front().unwrap().list_index;
            if front_idx > list_index {
                // The sender moved past this file before delivering all of it.
                drop(st);
                return Err(abort_push(&entry, emit, RxError::Failed));
            }
            if front_idx < list_index {
                let popped = st.queue.pop_front().unwrap();
                let raw = popped.raw_len as u64;
                st.buffered_raw_bytes = st.buffered_raw_bytes.saturating_sub(raw);
                st.unacked_consumed_bytes = st.unacked_consumed_bytes.saturating_add(raw);
                let ack = st.take_ack();
                drop(st);
                if let Some(msg) = ack {
                    let _ = emit(msg);
                }
                continue;
            }

            // Take front block out briefly so decompression runs without holding the lock.
            let mut blk = st.queue.pop_front().unwrap();
            let blk_raw_len = blk.raw_len as u64;
            let blk_offset = blk.offset;
            drop(st);

            if blk.decoded.is_none() {
                match decode_block_payload(&blk.data, blk.compressed, blk.raw_len as usize) {
                    Ok(dec) if dec.len() == blk.raw_len as usize => {
                        blk.data.clear();
                        blk.compressed = false;
                        blk.decoded = Some(dec);
                    }
                    // Undecodable, or not the size the block announced.
                    _ => return Err(abort_push(&entry, emit, RxError::Failed)),
                }
            }

            let decoded = blk.decoded.as_ref().unwrap();
            let rel = cur_offset.saturating_sub(blk_offset) as usize;
            let start_pos = rel.max(blk.consumed);
            let avail = decoded.len().saturating_sub(start_pos);
            // Never hand out more than the announced size, whatever the sender delivered.
            let need = (dst.len() - total)
                .min((file_size - cur_offset).min(usize::MAX as u64) as usize);
            let to_copy = avail.min(need);
            if to_copy > 0 {
                dst[total..total + to_copy]
                    .copy_from_slice(&decoded[start_pos..start_pos + to_copy]);
                total += to_copy;
                cur_offset += to_copy as u64;
                blk.consumed = start_pos + to_copy;
            }

            let ack_msg = {
                let mut st = entry.0.lock().unwrap();
                if blk.consumed >= decoded.len() {
                    st.buffered_raw_bytes = st.buffered_raw_bytes.saturating_sub(blk_raw_len);
                    st.unacked_consumed_bytes =
                        st.unacked_consumed_bytes.saturating_add(blk_raw_len);
                    st.take_ack()
                } else {
                    st.queue.push_front(blk);
                    None
                }
            };
            if let Some(msg) = ack_msg {
                let _ = emit(msg);
            }
        }

        Ok(total)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn on_stream_block(
        &self,
        conn_id: i32,
        stream_id: u32,
        list_index: u32,
        offset: u64,
        raw_len: u32,
        data: Vec<u8>,
        compressed: bool,
    ) {
        let Some(entry) = self.get_conn(conn_id) else {
            return;
        };
        let mut st = entry.0.lock().unwrap();
        if !st.active || st.stream_id != stream_id || st.done.is_some() {
            return;
        }
        // The sender never exceeds the in-flight window, never emits empty blocks, and sends
        // contiguously. Anything else is a broken or hostile peer.
        let contiguous = (list_index == st.next_expected_index
            && offset == st.next_expected_offset)
            || (list_index > st.next_expected_index && offset == 0);
        let len_ok = if compressed {
            !data.is_empty() && data.len() <= raw_len as usize
        } else {
            raw_len > 0 && data.len() == raw_len as usize
        };
        let in_flight_after = st
            .buffered_raw_bytes
            .saturating_add(st.unacked_consumed_bytes)
            .saturating_add(raw_len as u64);
        let within_window = raw_len > 0
            && raw_len <= STREAM_BLOCK_SIZE
            && in_flight_after <= STREAM_MAX_IN_FLIGHT_BYTES as u64;
        if !(contiguous && len_ok && within_window) {
            hbb_common::log::warn!(
                "clipboard stream {} protocol violation: contiguous={}, len_ok={}, within_window={}, block=(index={}, offset={}, raw_len={}, data_len={}, compressed={}), expected=(index={}, offset={}), in_flight_after={}, max_in_flight={}",
                stream_id,
                contiguous,
                len_ok,
                within_window,
                list_index,
                offset,
                raw_len,
                data.len(),
                compressed,
                st.next_expected_index,
                st.next_expected_offset,
                in_flight_after,
                STREAM_MAX_IN_FLIGHT_BYTES
            );
            st.done = Some("clipboard stream protocol violation".to_owned());
            entry.1.notify_all();
            return;
        }
        st.received_any = true;
        st.buffered_raw_bytes = st.buffered_raw_bytes.saturating_add(raw_len as u64);
        st.next_expected_index = list_index;
        st.next_expected_offset = offset.saturating_add(raw_len as u64);
        st.queue.push_back(RxBlock {
            list_index,
            offset,
            raw_len,
            data,
            compressed,
            decoded: None,
            consumed: 0,
        });
        entry.1.notify_all();
    }

    pub fn on_stream_done(
        &self,
        conn_id: i32,
        stream_id: u32,
        error: String,
        fallback_pull: bool,
    ) {
        let Some(entry) = self.get_conn(conn_id) else {
            return;
        };
        let mut st = entry.0.lock().unwrap();
        if !st.active || st.stream_id != stream_id {
            return;
        }
        if fallback_pull {
            let allow_fallback = !st.received_any && st.queue.is_empty();
            st.reset_push();
            if allow_fallback {
                st.fallback_pull = true;
            }
        } else {
            st.done = Some(error);
        }
        entry.1.notify_all();
    }

    pub fn abort_stream(&self, conn_id: i32) -> Option<u32> {
        let entry = self.get_conn(conn_id)?;
        let mut st = entry.0.lock().unwrap();
        let stream_id = st.active.then_some(st.stream_id);
        st.reset_push();
        entry.1.notify_all();
        stream_id
    }

    /// Cancel only when the closing OS file handle belongs to the stream currently in
    /// flight, so releasing a stale IStream cannot tear down a newer reader's transfer.
    pub fn abort_reader(
        &self,
        conn_id: i32,
        clip_data_id: i32,
        list_index: u32,
    ) -> Option<u32> {
        let entry = self.get_conn(conn_id)?;
        let mut st = entry.0.lock().unwrap();
        let serves_reader = st.active
            && st.clip_data_id == clip_data_id
            && (list_index == st.next_expected_index
                || st.queue.iter().any(|b| b.list_index == list_index));
        if !serves_reader {
            return None;
        }
        let stream_id = st.stream_id;
        st.reset_push();
        entry.1.notify_all();
        Some(stream_id)
    }

    pub fn cancel_conn(&self, conn_id: i32) {
        let entry = self.conns.lock().unwrap().remove(&conn_id);
        if let Some(e) = entry {
            let mut st = e.0.lock().unwrap();
            st.reset_push();
            e.1.notify_all();
        }
    }

    pub fn reset_all(&self) {
        let entries: Vec<_> = self.conns.lock().unwrap().drain().map(|(_, v)| v).collect();
        for e in entries {
            let mut st = e.0.lock().unwrap();
            st.reset_push();
            e.1.notify_all();
        }
    }
}

lazy_static::lazy_static! {
    static ref GLOBAL_RX: Arc<ClipStreamReceiver> = Arc::new(ClipStreamReceiver::new());
}

pub fn global() -> Arc<ClipStreamReceiver> {
    Arc::clone(&GLOBAL_RX)
}

pub fn cancel_conn(conn_id: i32) {
    GLOBAL_RX.cancel_conn(conn_id);
}

/// Ends the push stream of `conn_id` (a new file list or a dropped capability made it
/// stale) and returns its id so the caller can tell the source. Blocked readers fail.
pub fn abort_stream(conn_id: i32) -> Option<u32> {
    GLOBAL_RX.abort_stream(conn_id)
}

/// Called when an OS file handle/IStream that was using push closes before EOF. Frees the
/// buffered queue immediately and cancels the source worker instead of leaving both parked
/// until the idle timeout.
pub fn cancel_reader(conn_id: i32, clip_data_id: i32, list_index: u32) {
    if let Some(stream_id) = GLOBAL_RX.abort_reader(conn_id, clip_data_id, list_index) {
        let _ = crate::send_data(conn_id, ClipboardFile::StreamCancel { stream_id });
    }
}

pub fn reset_all() {
    GLOBAL_RX.reset_all();
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stream_tx::{
        ClipFileListResolver, ClipStreamSender, ResolvedStreamFile, StreamStartReq,
    };
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    struct TestResolver {
        entries: Vec<ResolvedStreamFile>,
    }

    impl ClipFileListResolver for TestResolver {
        fn resolve(
            &self,
            _conn_id: i32,
            _clip_data_id: i32,
            list_index: u32,
            _emit_audit: bool,
        ) -> ResolvedStreamFile {
            match self.entries.get(list_index as usize) {
                Some(ResolvedStreamFile::Disk {
                    path,
                    name_for_ext,
                    expected_size,
                    retired_mtime,
                    audit_files,
                }) => ResolvedStreamFile::Disk {
                    path: path.clone(),
                    name_for_ext: name_for_ext.clone(),
                    expected_size: *expected_size,
                    retired_mtime: *retired_mtime,
                    audit_files: audit_files.clone(),
                },
                Some(ResolvedStreamFile::Directory) => ResolvedStreamFile::Directory,
                _ => ResolvedStreamFile::EndOfList,
            }
        }
    }

    fn write_tmp(name: &str, data: &[u8]) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "rustdesk_clip_rx_{}_{}",
            name,
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join(name);
        std::fs::write(&p, data).unwrap();
        p
    }

    fn make_loopback_emit(
        conn_id: i32,
        tx_mgr: Arc<ClipStreamSender>,
        rx: Arc<ClipStreamReceiver>,
        resolver: Arc<dyn ClipFileListResolver>,
        starts: Arc<AtomicUsize>,
        cancels: Arc<AtomicUsize>,
        saw_audit: Arc<AtomicBool>,
    ) -> impl Fn(ClipboardFile) -> Result<(), CliprdrError> {
        move |msg: ClipboardFile| -> Result<(), CliprdrError> {
            match msg {
                ClipboardFile::StreamStart {
                    stream_id,
                    list_index,
                    offset,
                    clip_data_id,
                    max_in_flight,
                } => {
                    starts.fetch_add(1, Ordering::Relaxed);
                    let rx_clone = Arc::clone(&rx);
                    let audit_clone = Arc::clone(&saw_audit);
                    tx_mgr.start_stream(
                        conn_id,
                        StreamStartReq {
                            stream_id,
                            list_index,
                            offset,
                            clip_data_id,
                            max_in_flight,
                        },
                        Arc::clone(&resolver),
                        move |out| {
                            match out {
                                ClipboardFile::Files { .. } => {
                                    audit_clone.store(true, Ordering::Relaxed);
                                }
                                ClipboardFile::StreamBlock {
                                    stream_id,
                                    list_index,
                                    offset,
                                    raw_len,
                                    data,
                                    compressed,
                                } => rx_clone.on_stream_block(
                                    conn_id,
                                    stream_id,
                                    list_index,
                                    offset,
                                    raw_len,
                                    data,
                                    compressed,
                                ),
                                ClipboardFile::StreamDone {
                                    stream_id,
                                    error,
                                    fallback_pull,
                                } => rx_clone.on_stream_done(
                                    conn_id,
                                    stream_id,
                                    error,
                                    fallback_pull,
                                ),
                                _ => {}
                            }
                            Ok(())
                        },
                    );
                }
                ClipboardFile::StreamAck {
                    stream_id,
                    consumed_bytes,
                } => tx_mgr.on_ack(conn_id, stream_id, consumed_bytes),
                ClipboardFile::StreamCancel { stream_id } => {
                    cancels.fetch_add(1, Ordering::Relaxed);
                    tx_mgr.on_cancel(conn_id, stream_id);
                }
                _ => {}
            }
            Ok(())
        }
    }

    #[test]
    fn loopback_multi_file_uses_single_stream_start() {
        let f1_data = vec![b'M'; 300 * 1024];
        let f2_data = b"small second file".to_vec();
        let p1 = write_tmp("loop1.txt", &f1_data);
        let p_empty = write_tmp("empty.txt", &[]);
        let p2 = write_tmp("loop2.zip", &f2_data);

        let resolver: Arc<dyn ClipFileListResolver> = Arc::new(TestResolver {
            entries: vec![
                ResolvedStreamFile::Disk {
                    path: p1.clone(),
                    name_for_ext: "loop1.txt".into(),
                    expected_size: f1_data.len() as u64,
                    retired_mtime: None,
                    audit_files: Some(vec![("loop1.txt".into(), f1_data.len() as u64)]),
                },
                ResolvedStreamFile::Directory,
                ResolvedStreamFile::Disk {
                    path: p_empty.clone(),
                    name_for_ext: "empty.txt".into(),
                    expected_size: 0,
                    retired_mtime: None,
                    audit_files: None,
                },
                ResolvedStreamFile::Disk {
                    path: p2.clone(),
                    name_for_ext: "loop2.zip".into(),
                    expected_size: f2_data.len() as u64,
                    retired_mtime: None,
                    audit_files: None,
                },
            ],
        });
        let tx_mgr = Arc::new(ClipStreamSender::new());
        let rx = Arc::new(ClipStreamReceiver::new());
        let starts = Arc::new(AtomicUsize::new(0));
        let cancels = Arc::new(AtomicUsize::new(0));
        let saw_audit = Arc::new(AtomicBool::new(false));
        let emit = make_loopback_emit(
            1,
            tx_mgr,
            Arc::clone(&rx),
            resolver,
            Arc::clone(&starts),
            cancels,
            Arc::clone(&saw_audit),
        );

        // Read file 1 in 64 KiB slices (simulating Explorer IStream::Read).
        let mut out1 = Vec::new();
        let mut pos = 0u64;
        let mut buf = vec![0u8; 64 * 1024];
        while pos < f1_data.len() as u64 {
            let n = rx
                .read(
                    1,
                    99,
                    0,
                    pos,
                    f1_data.len() as u64,
                    &mut buf,
                    Duration::from_secs(5),
                    &|| false,
                    &emit,
                )
                .unwrap();
            assert!(n > 0);
            out1.extend_from_slice(&buf[..n]);
            pos += n as u64;
        }
        assert_eq!(out1, f1_data);

        // Read file 2 at index 3 (skipping directory and empty file) using the same stream.
        let mut out2 = vec![0u8; f2_data.len()];
        let n = rx
            .read(
                1,
                99,
                3,
                0,
                f2_data.len() as u64,
                &mut out2,
                Duration::from_secs(5),
                &|| false,
                &emit,
            )
            .unwrap();
        assert_eq!(&out2[..n], &f2_data[..]);
        assert!(saw_audit.load(Ordering::Relaxed));
        assert_eq!(starts.load(Ordering::Relaxed), 1);

        let _ = std::fs::remove_dir_all(p1.parent().unwrap());
        let _ = std::fs::remove_dir_all(p_empty.parent().unwrap());
        let _ = std::fs::remove_dir_all(p2.parent().unwrap());
    }

    #[test]
    fn fallback_pull_only_allowed_before_first_block() {
        let rx = Arc::new(ClipStreamReceiver::new());
        let mut dst = vec![0u8; 32];

        // Before any block: fallback_pull succeeds.
        let rx_c = Arc::clone(&rx);
        let err = rx
            .read(
                7,
                55,
                0,
                0,
                32,
                &mut dst,
                Duration::from_secs(2),
                &|| false,
                &move |msg| {
                    if let ClipboardFile::StreamStart { stream_id, .. } = msg {
                        rx_c.on_stream_done(7, stream_id, String::new(), true);
                    }
                    Ok(())
                },
            )
            .unwrap_err();
        assert_eq!(err, RxError::FallbackPull);

        // After a block has arrived: fallback_pull is rejected.
        let rx_c = Arc::clone(&rx);
        let err = rx
            .read(
                7,
                56,
                0,
                0,
                32,
                &mut dst,
                Duration::from_secs(2),
                &|| false,
                &move |msg| {
                    if let ClipboardFile::StreamStart { stream_id, .. } = msg {
                        rx_c.on_stream_block(7, stream_id, 0, 0, 4, b"abcd".to_vec(), false);
                        rx_c.on_stream_done(7, stream_id, String::new(), true);
                    }
                    Ok(())
                },
            )
            .unwrap_err();
        assert_ne!(err, RxError::FallbackPull);
    }

    #[test]
    fn seek_reuses_prefetched_window_and_restarts_on_backward_seek() {
        let data: Vec<u8> = (0..512 * 1024)
            .map(|i| ((i * 131 + i / 251) % 256) as u8)
            .collect();
        let p = write_tmp("seek.bin", &data);
        let resolver: Arc<dyn ClipFileListResolver> = Arc::new(TestResolver {
            entries: vec![ResolvedStreamFile::Disk {
                path: p.clone(),
                name_for_ext: "seek.bin".into(),
                expected_size: data.len() as u64,
                retired_mtime: None,
                audit_files: None,
            }],
        });
        let tx_mgr = Arc::new(ClipStreamSender::new());
        let rx = Arc::new(ClipStreamReceiver::new());
        let starts = Arc::new(AtomicUsize::new(0));
        let cancels = Arc::new(AtomicUsize::new(0));
        let emit = make_loopback_emit(
            10,
            tx_mgr,
            Arc::clone(&rx),
            resolver,
            Arc::clone(&starts),
            Arc::clone(&cancels),
            Arc::new(AtomicBool::new(false)),
        );

        let mut buf = vec![0u8; 4096];
        let n0 = rx
            .read(
                10,
                77,
                0,
                0,
                data.len() as u64,
                &mut buf,
                Duration::from_secs(5),
                &|| false,
                &emit,
            )
            .unwrap();
        assert_eq!(&buf[..n0], &data[..n0]);

        // Wait briefly for the push worker to prefetch past 200 KiB, then seek forward into it.
        std::thread::sleep(Duration::from_millis(30));
        let fwd_off = 200 * 1024usize;
        let mut fwd_buf = vec![0u8; 16 * 1024];
        let n1 = rx
            .read(
                10,
                77,
                0,
                fwd_off as u64,
                data.len() as u64,
                &mut fwd_buf,
                Duration::from_secs(5),
                &|| false,
                &emit,
            )
            .unwrap();
        assert_eq!(&fwd_buf[..n1], &data[fwd_off..fwd_off + n1]);
        assert_eq!(starts.load(Ordering::Relaxed), 1);
        assert_eq!(cancels.load(Ordering::Relaxed), 0);

        // Backward seek cancels the active stream and starts a new one.
        let n2 = rx
            .read(
                10,
                77,
                0,
                0,
                data.len() as u64,
                &mut buf,
                Duration::from_secs(5),
                &|| false,
                &emit,
            )
            .unwrap();
        assert_eq!(&buf[..n2], &data[..n2]);
        assert_eq!(starts.load(Ordering::Relaxed), 2);
        assert_eq!(cancels.load(Ordering::Relaxed), 1);

        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    #[test]
    fn abort_and_cancel_conn_wake_blocked_read_immediately() {
        let rx = Arc::new(ClipStreamReceiver::new());
        for (conn_id, use_abort) in [(88, false), (96, true)] {
            let rx_reader = Arc::clone(&rx);
            let t0 = Instant::now();
            let reader = std::thread::spawn(move || {
                let mut buf = vec![0u8; 4096];
                rx_reader.read(
                    conn_id,
                    123,
                    0,
                    0,
                    1024 * 1024,
                    &mut buf,
                    Duration::from_secs(30),
                    &|| false,
                    &|_| Ok(()),
                )
            });
            std::thread::sleep(Duration::from_millis(20));
            if use_abort {
                assert!(rx.abort_stream(conn_id).is_some());
                assert_eq!(rx.abort_stream(conn_id), None);
            } else {
                rx.cancel_conn(conn_id);
            }
            assert_eq!(reader.join().unwrap(), Err(RxError::Failed));
            assert!(t0.elapsed() < Duration::from_millis(500));
        }
    }

    #[test]
    fn rejects_blocks_beyond_window_or_not_contiguous() {
        let rx = Arc::new(ClipStreamReceiver::new());
        let entry = rx.get_or_create_conn(92);
        {
            let mut st = entry.0.lock().unwrap();
            st.active = true;
            st.stream_id = 43;
        }
        // Not contiguous with the expected (index 0, offset 0).
        rx.on_stream_block(92, 43, 0, 5, 16, vec![0u8; 16], false);
        assert!(entry.0.lock().unwrap().done.is_some());
        assert!(entry.0.lock().unwrap().queue.is_empty());

        // Block exceeding STREAM_MAX_IN_FLIGHT_BYTES window.
        let entry = rx.get_or_create_conn(93);
        {
            let mut st = entry.0.lock().unwrap();
            st.active = true;
            st.stream_id = 44;
            st.buffered_raw_bytes = STREAM_MAX_IN_FLIGHT_BYTES as u64 - 1024;
        }
        rx.on_stream_block(93, 44, 0, 0, 4096, vec![0u8; 4096], false);
        assert!(entry.0.lock().unwrap().done.is_some());
        assert!(entry.0.lock().unwrap().queue.is_empty());

        // Zero-length and oversized (> STREAM_BLOCK_SIZE) blocks are rejected.
        for (cid, raw_len, data_len) in [
            (94, 0, 0usize),
            (96, STREAM_BLOCK_SIZE + 1, STREAM_BLOCK_SIZE as usize + 1),
        ] {
            let entry = rx.get_or_create_conn(cid);
            {
                let mut st = entry.0.lock().unwrap();
                st.active = true;
                st.stream_id = 45;
            }
            rx.on_stream_block(cid, 45, 0, 0, raw_len, vec![0u8; data_len], false);
            assert!(entry.0.lock().unwrap().done.is_some());
            assert!(entry.0.lock().unwrap().queue.is_empty());
        }
    }

    #[test]
    fn silent_peer_times_out_without_fallback_pull() {
        let rx = ClipStreamReceiver::new();
        let sent = Mutex::new(Vec::new());
        let emit = |m: ClipboardFile| {
            sent.lock().unwrap().push(m);
            Ok(())
        };
        let mut buf = vec![0u8; 4096];
        let res = rx.read(
            95,
            5,
            0,
            0,
            1024 * 1024,
            &mut buf,
            Duration::from_millis(300),
            &|| false,
            &emit,
        );
        assert_eq!(res, Err(RxError::Timeout));
        let sent = sent.lock().unwrap();
        assert!(matches!(sent[0], ClipboardFile::StreamStart { .. }));
        assert!(matches!(sent[1], ClipboardFile::StreamCancel { .. }));
        assert!(!sent
            .iter()
            .any(|m| matches!(m, ClipboardFile::FileContentsRequest { .. })));
    }

    #[test]
    fn abort_reader_only_cancels_matching_stream() {
        let rx = Arc::new(ClipStreamReceiver::new());
        let rx_c = Arc::clone(&rx);
        let starts = Arc::new(AtomicUsize::new(0));
        let starts_c = Arc::clone(&starts);
        let data: Vec<u8> = (0..64 * 1024).map(|i| (i % 251) as u8).collect();
        let data_c = data.clone();
        let emit = move |msg: ClipboardFile| -> Result<(), CliprdrError> {
            if let ClipboardFile::StreamStart { stream_id, .. } = msg {
                starts_c.fetch_add(1, Ordering::Relaxed);
                rx_c.on_stream_block(98, stream_id, 0, 0, data_c.len() as u32, data_c.clone(), false);
            }
            Ok(())
        };
        let mut first = vec![0u8; 4096];
        assert_eq!(
            rx.read(98, 5, 0, 0, 1024 * 1024, &mut first, Duration::from_millis(300), &|| false, &emit),
            Ok(4096)
        );
        assert_eq!(rx.abort_reader(98, 6, 0), None);
        assert_eq!(rx.abort_reader(98, 5, 99), None);
        let mut next = vec![0u8; 4096];
        assert_eq!(
            rx.read(98, 5, 0, 4096, 1024 * 1024, &mut next, Duration::from_millis(300), &|| false, &|_| Ok(())),
            Ok(4096)
        );
        assert_eq!(starts.load(Ordering::Relaxed), 1);
        assert!(rx.abort_reader(98, 5, 0).is_some());
        assert_eq!(rx.abort_reader(98, 5, 0), None);
    }
}
