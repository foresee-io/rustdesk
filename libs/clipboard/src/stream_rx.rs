//! Platform-independent receiver for credit-driven push clipboard streams.

use crate::{
    pipe_ctrl::{AdaptivePipeCtrl, PIPE_INIT_CREDITS, PIPE_MAX_IN_FLIGHT_BYTES, PIPE_STREAM_MAX_BLOCK_SIZE},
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

struct ConnRxState {
    // Push-stream state
    active: bool,
    clip_data_id: i32,
    stream_id: u32,
    next_expected_index: u32,
    next_expected_offset: u64,
    cur_file_size: u64,
    queue: VecDeque<RxBlock>,
    buffered_raw_bytes: u64,
    in_flight_credits: u64,
    /// Raw bytes granted (initial credits included) and received on the current stream.
    granted_total: u64,
    recv_total: u64,
    /// `(sent_at, granted_total before the grant)` of every grant the sender has not yet
    /// answered. The sender can only pass that byte count once the grant reached it, so the
    /// first block beyond it measures the round trip (see `on_stream_block`).
    credit_marks: VecDeque<(Instant, u64)>,
    done: Option<String>, // error message (empty on clean end-of-list)
    fallback_pull: bool,
    ctrl: AdaptivePipeCtrl,
}

impl Default for ConnRxState {
    fn default() -> Self {
        Self {
            active: false,
            clip_data_id: 0,
            stream_id: 0,
            next_expected_index: 0,
            next_expected_offset: 0,
            cur_file_size: 0,
            queue: VecDeque::new(),
            buffered_raw_bytes: 0,
            in_flight_credits: 0,
            granted_total: 0,
            recv_total: 0,
            credit_marks: VecDeque::new(),
            done: None,
            fallback_pull: false,
            ctrl: AdaptivePipeCtrl::new(),
        }
    }
}

impl ConnRxState {
    fn reset_push(&mut self) {
        self.active = false;
        self.queue.clear();
        self.buffered_raw_bytes = 0;
        self.in_flight_credits = 0;
        self.granted_total = 0;
        self.recv_total = 0;
        self.credit_marks.clear();
        self.done = None;
        self.fallback_pull = false;
        self.ctrl.reset();
    }

    fn has_or_expects(&self, clip_data_id: i32, list_index: u32, offset: u64) -> bool {
        if !self.active || self.clip_data_id != clip_data_id {
            return false;
        }
        if self
            .queue
            .iter()
            .any(|b| b.list_index == list_index && offset >= b.offset + b.consumed as u64 && offset < b.offset + b.raw_len as u64)
        {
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

/// Ends the current push stream after a failure the sender cannot know about.
fn abort_push(
    entry: &Arc<(Mutex<ConnRxState>, Condvar)>,
    emit: &dyn Fn(ClipboardFile) -> Result<(), CliprdrError>,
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
    RxError::Failed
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
                        st.buffered_raw_bytes =
                            st.buffered_raw_bytes.saturating_sub(popped.raw_len as u64);
                    } else {
                        break;
                    }
                }
            } else {
                if st.active && st.stream_id != 0 {
                    cancel_old = Some(st.stream_id);
                }
                st.reset_push();
                let stream_id = self.alloc_stream_id();
                let init_credits = PIPE_INIT_CREDITS;
                let block_size = st.ctrl.stream_block_size();
                st.active = true;
                st.clip_data_id = clip_data_id;
                st.stream_id = stream_id;
                st.next_expected_index = list_index;
                st.next_expected_offset = offset;
                st.cur_file_size = file_size;
                st.in_flight_credits = init_credits as u64;
                st.granted_total = init_credits as u64;
                st.credit_marks.push_back((Instant::now(), 0));
                start_msg = Some(ClipboardFile::StreamStart {
                    stream_id,
                    list_index,
                    offset,
                    clip_data_id,
                    initial_credits: init_credits,
                    block_size,
                });
            }
        }

        if let Some(old_id) = cancel_old {
            let _ = emit(ClipboardFile::StreamCancel { stream_id: old_id });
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
                    let sid = st.active.then_some(st.stream_id);
                    st.reset_push();
                    drop(st);
                    if let Some(stream_id) = sid {
                        let _ = emit(ClipboardFile::StreamCancel { stream_id });
                    }
                    return Err(RxError::Stopped);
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
                    // Either the sender failed, or it ended the list while this file is
                    // still incomplete (it was shorter than announced): never report the
                    // latter as a short read, which the OS would take as the end of file.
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
                    let sid = st.active.then_some(st.stream_id);
                    st.reset_push();
                    drop(st);
                    if let Some(stream_id) = sid {
                        let _ = emit(ClipboardFile::StreamCancel { stream_id });
                    }
                    return Err(RxError::Timeout);
                }
                let (guard, _) = entry.1.wait_timeout(st, CV_POLL_INTERVAL).unwrap();
                st = guard;
            }

            let front_idx = st.queue.front().unwrap().list_index;
            if front_idx > list_index {
                // The sender moved past this file before delivering all of it.
                drop(st);
                return Err(abort_push(&entry, emit));
            }
            if front_idx < list_index {
                let popped = st.queue.pop_front().unwrap();
                st.buffered_raw_bytes =
                    st.buffered_raw_bytes.saturating_sub(popped.raw_len as u64);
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
                    _ => return Err(abort_push(&entry, emit)),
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
                dst[total..total + to_copy].copy_from_slice(&decoded[start_pos..start_pos + to_copy]);
                total += to_copy;
                cur_offset += to_copy as u64;
                blk.consumed = start_pos + to_copy;
            }

            let mut credit_msg: Option<ClipboardFile> = None;
            {
                let mut st = entry.0.lock().unwrap();
                if blk.consumed >= decoded.len() {
                    st.buffered_raw_bytes = st.buffered_raw_bytes.saturating_sub(blk_raw_len);
                    let target = st.ctrl.target_in_flight_bytes();
                    let bs = st.ctrl.stream_block_size();
                    let outstanding = st.in_flight_credits.saturating_add(st.buffered_raw_bytes);
                    let delta = target.saturating_sub(outstanding);
                    if st.active && st.done.is_none() && delta >= bs as u64 {
                        let add = delta.min(u32::MAX as u64) as u32;
                        // Only time a grant given to a sender with zero unreceived credit:
                        // then `before == recv_total` and the mark times the new credit round trip
                        // instead of draining prior in-flight credits or queued blocks.
                        let sample_rtt = st.in_flight_credits == 0 && st.credit_marks.is_empty();
                        st.in_flight_credits = st.in_flight_credits.saturating_add(add as u64);
                        let before = st.granted_total;
                        if sample_rtt {
                            st.credit_marks.push_back((Instant::now(), before));
                        }
                        st.granted_total = before.saturating_add(add as u64);
                        credit_msg = Some(ClipboardFile::StreamCredit {
                            stream_id: st.stream_id,
                            add_bytes: add,
                            block_size: bs,
                        });
                    }
                } else {
                    st.queue.push_front(blk);
                }
            }
            if let Some(msg) = credit_msg {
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
        // The sender never exceeds granted credit, never emits empty blocks, and sends
        // contiguously. Anything else is a broken or hostile peer: latch the failure once
        // (done.is_some() above drops later blocks without re-logging).
        let contiguous = (list_index == st.next_expected_index
            && offset == st.next_expected_offset)
            || (list_index > st.next_expected_index && offset == 0);
        let len_ok = if compressed {
            !data.is_empty() && data.len() <= raw_len as usize
        } else {
            raw_len > 0 && data.len() == raw_len as usize
        };
        let within_credit = raw_len > 0
            && raw_len <= PIPE_STREAM_MAX_BLOCK_SIZE
            && (raw_len as u64) <= st.in_flight_credits
            && st.buffered_raw_bytes.saturating_add(raw_len as u64) <= PIPE_MAX_IN_FLIGHT_BYTES;
        if !(contiguous && len_ok && within_credit) {
            hbb_common::log::warn!(
                "clipboard stream {} protocol violation: contiguous={}, len_ok={}, within_credit={}, block=(index={}, offset={}, raw_len={}, data_len={}, compressed={}), expected=(index={}, offset={}), in_flight_credits={}, max_block={}",
                stream_id,
                contiguous,
                len_ok,
                within_credit,
                list_index,
                offset,
                raw_len,
                data.len(),
                compressed,
                st.next_expected_index,
                st.next_expected_offset,
                st.in_flight_credits,
                PIPE_STREAM_MAX_BLOCK_SIZE
            );
            st.done = Some("clipboard stream protocol violation".to_owned());
            entry.1.notify_all();
            return;
        }
        // The RTT is the time from a credit grant to the first byte beyond what was granted
        // before it: the sender could not send that byte earlier. Sampling per block instead
        // would time the gap between blocks, which hides queuing behind a slow link.
        st.recv_total = st.recv_total.saturating_add(raw_len as u64);
        let mut answered: Option<Instant> = None;
        while let Some(&(sent_at, before)) = st.credit_marks.front() {
            if st.recv_total > before {
                answered = Some(sent_at);
                st.credit_marks.pop_front();
            } else {
                break;
            }
        }
        if let Some(sent_at) = answered {
            let rtt_us = sent_at.elapsed().as_micros() as u64;
            st.ctrl.on_block_arrived(rtt_us);
        }
        st.in_flight_credits = st.in_flight_credits.saturating_sub(raw_len as u64);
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
            let allow_fallback = st.recv_total == 0 && st.queue.is_empty();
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
    use crate::stream_tx::{ClipFileListResolver, ClipStreamSender, ResolvedStreamFile, StreamStartReq};
    use std::path::PathBuf;
    use std::sync::atomic::AtomicUsize;

    struct TestResolver {
        files: Vec<(PathBuf, String, u64)>,
    }

    impl ClipFileListResolver for TestResolver {
        fn resolve(
            &self,
            _conn_id: i32,
            _clip_data_id: i32,
            list_index: u32,
            _emit_audit: bool,
        ) -> ResolvedStreamFile {
            match self.files.get(list_index as usize) {
                Some((p, name, size)) => ResolvedStreamFile::Disk {
                    path: p.clone(),
                    name_for_ext: name.clone(),
                    expected_size: *size,
                    retired_mtime: None,
                    audit_files: None,
                },
                None => ResolvedStreamFile::EndOfList,
            }
        }
    }

    fn write_tmp(name: &str, data: &[u8]) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("rustdesk_clip_rx_{}_{}", name, std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join(name);
        std::fs::write(&p, data).unwrap();
        p
    }

    #[test]
    fn loopback_multi_file_uses_single_stream_start() {
        let f1_data = vec![b'M'; 300 * 1024];
        let f2_data = b"small second file".to_vec();
        let p1 = write_tmp("loop1.txt", &f1_data);
        let p2 = write_tmp("loop2.txt", &f2_data);

        let resolver: Arc<dyn ClipFileListResolver> = Arc::new(TestResolver {
            files: vec![
                (p1.clone(), "loop1.txt".into(), f1_data.len() as u64),
                (p2.clone(), "loop2.txt".into(), f2_data.len() as u64),
            ],
        });
        let tx_mgr = Arc::new(ClipStreamSender::new());
        let rx = Arc::new(ClipStreamReceiver::new());
        let start_count = Arc::new(AtomicUsize::new(0));

        let emit = {
            let tx_mgr = Arc::clone(&tx_mgr);
            let rx = Arc::clone(&rx);
            let resolver = Arc::clone(&resolver);
            let start_count = Arc::clone(&start_count);
            move |msg: ClipboardFile| -> Result<(), CliprdrError> {
                match msg {
                    ClipboardFile::StreamStart {
                        stream_id,
                        list_index,
                        offset,
                        clip_data_id,
                        initial_credits,
                        block_size,
                    } => {
                        start_count.fetch_add(1, Ordering::Relaxed);
                        let rx_clone = Arc::clone(&rx);
                        tx_mgr.start_stream(
                            1,
                            StreamStartReq {
                                stream_id,
                                list_index,
                                offset,
                                clip_data_id,
                                initial_credits,
                                block_size,
                            },
                            Arc::clone(&resolver),
                            move |out| {
                                match out {
                                    ClipboardFile::StreamBlock {
                                        stream_id,
                                        list_index,
                                        offset,
                                        raw_len,
                                        data,
                                        compressed,
                                    } => rx_clone.on_stream_block(
                                        1,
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
                                        1,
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
                    ClipboardFile::StreamCredit {
                        stream_id,
                        add_bytes,
                        block_size,
                    } => tx_mgr.on_credit(1, stream_id, add_bytes, block_size),
                    ClipboardFile::StreamCancel { stream_id } => tx_mgr.on_cancel(1, stream_id),
                    _ => {}
                }
                Ok(())
            }
        };

        // Read file 1 in 64 KiB slices (simulating Explorer IStream::Read).
        let mut out1 = Vec::new();
        let mut pos = 0u64;
        let mut buf = vec![0u8; 64 * 1024];
        while pos < f1_data.len() as u64 {
            let n = rx
                .read(1, 99, 0, pos, f1_data.len() as u64, &mut buf, Duration::from_secs(5), &|| false, &emit)
                .unwrap();
            assert!(n > 0);
            out1.extend_from_slice(&buf[..n]);
            pos += n as u64;
        }
        assert_eq!(out1, f1_data);

        // Read file 2: should reuse the prefetched push stream (still 1 StreamStart!).
        let mut out2 = vec![0u8; f2_data.len()];
        let n = rx
            .read(1, 99, 1, 0, f2_data.len() as u64, &mut out2, Duration::from_secs(5), &|| false, &emit)
            .unwrap();
        assert_eq!(&out2[..n], &f2_data[..]);
        assert_eq!(start_count.load(Ordering::Relaxed), 1);

        let _ = std::fs::remove_dir_all(p1.parent().unwrap());
        let _ = std::fs::remove_dir_all(p2.parent().unwrap());
    }

    #[test]
    fn early_fallback_before_any_block_returns_to_pull() {
        let rx = Arc::new(ClipStreamReceiver::new());
        let rx_clone = Arc::clone(&rx);
        let emit = move |msg: ClipboardFile| -> Result<(), CliprdrError> {
            if let ClipboardFile::StreamStart { stream_id, .. } = msg {
                rx_clone.on_stream_done(7, stream_id, String::new(), true);
            }
            Ok(())
        };

        let mut dst = vec![0u8; 32];
        let err = rx
            .read(7, 55, 0, 0, 32, &mut dst, Duration::from_secs(2), &|| false, &emit)
            .unwrap_err();
        assert_eq!(err, RxError::FallbackPull);
    }

    #[test]
    fn fallback_after_stream_blocks_is_rejected() {
        let rx = Arc::new(ClipStreamReceiver::new());
        let rx_clone = Arc::clone(&rx);
        let emit = move |msg: ClipboardFile| -> Result<(), CliprdrError> {
            if let ClipboardFile::StreamStart { stream_id, .. } = msg {
                rx_clone.on_stream_block(7, stream_id, 0, 0, 4, b"abcd".to_vec(), false);
                rx_clone.on_stream_done(7, stream_id, String::new(), true);
            }
            Ok(())
        };

        let mut dst = vec![0u8; 32];
        let err = rx
            .read(7, 55, 0, 0, 32, &mut dst, Duration::from_secs(2), &|| false, &emit)
            .unwrap_err();
        assert_ne!(err, RxError::FallbackPull);
    }

    #[test]
    fn backward_seek_cancels_previous_stream_and_restarts() {
        let data: Vec<u8> = (0u8..=255).cycle().take(256 * 1024).collect();
        let p = write_tmp("seek.bin", &data);
        let resolver: Arc<dyn ClipFileListResolver> = Arc::new(TestResolver {
            files: vec![(p.clone(), "seek.bin".into(), data.len() as u64)],
        });
        let tx_mgr = Arc::new(ClipStreamSender::new());
        let rx = Arc::new(ClipStreamReceiver::new());
        let starts = Arc::new(AtomicUsize::new(0));
        let cancels = Arc::new(AtomicUsize::new(0));

        let emit = {
            let tx_mgr = Arc::clone(&tx_mgr);
            let rx = Arc::clone(&rx);
            let resolver = Arc::clone(&resolver);
            let starts = Arc::clone(&starts);
            let cancels = Arc::clone(&cancels);
            move |msg: ClipboardFile| -> Result<(), CliprdrError> {
                match msg {
                    ClipboardFile::StreamStart {
                        stream_id,
                        list_index,
                        offset,
                        clip_data_id,
                        initial_credits,
                        block_size,
                    } => {
                        starts.fetch_add(1, Ordering::Relaxed);
                        let rx_clone = Arc::clone(&rx);
                        tx_mgr.start_stream(
                            10,
                            StreamStartReq {
                                stream_id,
                                list_index,
                                offset,
                                clip_data_id,
                                initial_credits,
                                block_size,
                            },
                            Arc::clone(&resolver),
                            move |out| {
                                match out {
                                    ClipboardFile::StreamBlock {
                                        stream_id,
                                        list_index,
                                        offset,
                                        raw_len,
                                        data,
                                        compressed,
                                    } => rx_clone.on_stream_block(
                                        10,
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
                                        10,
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
                    ClipboardFile::StreamCredit {
                        stream_id,
                        add_bytes,
                        block_size,
                    } => tx_mgr.on_credit(10, stream_id, add_bytes, block_size),
                    ClipboardFile::StreamCancel { stream_id } => {
                        cancels.fetch_add(1, Ordering::Relaxed);
                        tx_mgr.on_cancel(10, stream_id);
                    }
                    _ => {}
                }
                Ok(())
            }
        };

        let mut buf1 = vec![0u8; 4096];
        let n1 = rx
            .read(10, 77, 0, 128 * 1024, data.len() as u64, &mut buf1, Duration::from_secs(5), &|| false, &emit)
            .unwrap();
        assert_eq!(&buf1[..n1], &data[128 * 1024..128 * 1024 + n1]);

        let mut buf2 = vec![0u8; 4096];
        let n2 = rx
            .read(10, 77, 0, 0, data.len() as u64, &mut buf2, Duration::from_secs(5), &|| false, &emit)
            .unwrap();
        assert_eq!(&buf2[..n2], &data[..n2]);
        assert_eq!(starts.load(Ordering::Relaxed), 2);
        assert_eq!(cancels.load(Ordering::Relaxed), 1);

        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    #[test]
    fn cancel_conn_wakes_blocked_read_immediately() {
        let rx = Arc::new(ClipStreamReceiver::new());
        let rx_reader = Arc::clone(&rx);
        let t0 = Instant::now();
        let reader = std::thread::spawn(move || {
            let mut buf = vec![0u8; 4096];
            rx_reader.read(
                88,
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
        rx.cancel_conn(88);
        let res = reader.join().unwrap();
        assert_eq!(res, Err(RxError::Failed));
        assert!(t0.elapsed() < Duration::from_millis(500));
    }

    #[test]
    fn rejects_blocks_beyond_credit_or_not_contiguous() {
        let rx = Arc::new(ClipStreamReceiver::new());
        let entry = rx.get_or_create_conn(92);
        {
            let mut st = entry.0.lock().unwrap();
            st.active = true;
            st.stream_id = 43;
            st.in_flight_credits = 4096;
        }
        // Not contiguous with the expected (index 0, offset 0).
        rx.on_stream_block(92, 43, 0, 5, 16, vec![0u8; 16], false);
        assert!(entry.0.lock().unwrap().done.is_some());
        assert!(entry.0.lock().unwrap().queue.is_empty());

        let entry = rx.get_or_create_conn(93);
        {
            let mut st = entry.0.lock().unwrap();
            st.active = true;
            st.stream_id = 44;
            st.in_flight_credits = 4096;
        }
        // Far more than granted.
        let n = PIPE_STREAM_MAX_BLOCK_SIZE;
        rx.on_stream_block(93, 44, 0, 0, n, vec![0u8; n as usize], false);
        assert!(entry.0.lock().unwrap().done.is_some());
        assert!(entry.0.lock().unwrap().queue.is_empty());

        // Zero-length and credit-overdraft blocks are rejected on a fresh stream.
        for (cid, raw_len, data_len) in [(94, 0, 0usize), (96, 8192, 8192usize)] {
            let entry = rx.get_or_create_conn(cid);
            {
                let mut st = entry.0.lock().unwrap();
                st.active = true;
                st.stream_id = 45;
                st.in_flight_credits = 4096;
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
        // A silent peer times out directly; we must not auto-fallback to pull on timeout.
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
    fn abort_stream_fails_blocked_reader_and_reports_id() {
        let rx = Arc::new(ClipStreamReceiver::new());
        let rx_reader = Arc::clone(&rx);
        let reader = std::thread::spawn(move || {
            let mut buf = vec![0u8; 4096];
            rx_reader.read(
                96,
                9,
                0,
                0,
                1024 * 1024,
                &mut buf,
                Duration::from_secs(30),
                &|| false,
                &|_| Ok(()),
            )
        });
        std::thread::sleep(Duration::from_millis(50));
        let sid = rx.abort_stream(96);
        assert!(sid.is_some());
        assert_eq!(reader.join().unwrap(), Err(RxError::Failed));
        assert_eq!(rx.abort_stream(96), None);
    }

    fn seeded_rx(
        conn_id: i32,
        clip_data_id: i32,
        data: Arc<Vec<u8>>,
    ) -> (Arc<ClipStreamReceiver>, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let rx = Arc::new(ClipStreamReceiver::new());
        let starts = Arc::new(AtomicUsize::new(0));
        let cancels = Arc::new(AtomicUsize::new(0));
        let (rx_c, starts_c, cancels_c) = (Arc::clone(&rx), Arc::clone(&starts), Arc::clone(&cancels));
        let data_c = Arc::clone(&data);
        let emit = move |msg: ClipboardFile| -> Result<(), CliprdrError> {
            match msg {
                ClipboardFile::StreamStart { stream_id, .. } => {
                    starts_c.fetch_add(1, Ordering::Relaxed);
                    let block_len = 64 * 1024;
                    for i in 0..8u64 {
                        let off = i * block_len as u64;
                        let chunk = data_c[(off as usize)..(off as usize + block_len)].to_vec();
                        rx_c.on_stream_block(
                            conn_id,
                            stream_id,
                            0,
                            off,
                            block_len as u32,
                            chunk,
                            false,
                        );
                    }
                }
                ClipboardFile::StreamCancel { .. } => {
                    cancels_c.fetch_add(1, Ordering::Relaxed);
                }
                _ => {}
            }
            Ok(())
        };
        let mut first = vec![0u8; 4096];
        assert_eq!(
            rx.read(
                conn_id,
                clip_data_id,
                0,
                0,
                1024 * 1024,
                &mut first,
                Duration::from_millis(300),
                &|| false,
                &emit,
            ),
            Ok(4096)
        );
        assert_eq!(&first[..], &data[..4096]);
        (rx, starts, cancels)
    }

    #[test]
    fn seek_into_prefetched_window_reuses_stream() {
        let data: Arc<Vec<u8>> = Arc::new(
            (0..512 * 1024)
                .map(|i| ((i * 131 + i / 251) % 256) as u8)
                .collect(),
        );
        let (rx, starts, cancels) = seeded_rx(97, 3, Arc::clone(&data));
        let mut buf = vec![0u8; 16 * 1024];
        let off = 200 * 1024usize;
        let n = rx
            .read(
                97,
                3,
                0,
                off as u64,
                1024 * 1024,
                &mut buf,
                Duration::from_millis(300),
                &|| false,
                &|_| Ok(()),
            )
            .unwrap();
        assert_eq!(n, buf.len());
        assert_eq!(&buf[..], &data[off..off + n]);
        assert_eq!(starts.load(Ordering::Relaxed), 1);
        assert_eq!(cancels.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn abort_reader_only_cancels_matching_stream() {
        let data: Arc<Vec<u8>> = Arc::new((0..512 * 1024).map(|i| (i % 251) as u8).collect());
        let (rx, starts, _) = seeded_rx(98, 5, Arc::clone(&data));
        assert_eq!(rx.abort_reader(98, 6, 0), None);
        assert_eq!(rx.abort_reader(98, 5, 99), None);
        let mut next = vec![0u8; 4096];
        assert_eq!(
            rx.read(
                98,
                5,
                0,
                4096,
                1024 * 1024,
                &mut next,
                Duration::from_millis(300),
                &|| false,
                &|_| Ok(()),
            ),
            Ok(4096)
        );
        assert_eq!(starts.load(Ordering::Relaxed), 1);
        assert!(rx.abort_reader(98, 5, 0).is_some());
        assert_eq!(rx.abort_reader(98, 5, 0), None);
    }
}