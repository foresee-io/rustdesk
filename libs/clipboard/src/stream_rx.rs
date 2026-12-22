//! Platform-independent unified receiver / read-ahead engine for clipboard file streams.
//!
//! Uses credit-driven push streaming (`CliprdrStreamStart` / `Credit` / `Cancel` /
//! `StreamBlock` / `StreamDone`) when the source announced it in its latest `FormatList` (`set_conn_fast_path`).
//! When the sender signals `fallback_pull = true` (e.g., Windows OLE virtual stream),
//! transparently falls back to pipelined `FileContentsRequest` / `FileContentsResponse`
//! driven by the same `AdaptivePipeCtrl`.

use crate::{
    pipe_ctrl::{
        AdaptivePipeCtrl, PIPE_INIT_CREDITS, PIPE_MAX_SLOTS, PIPE_MIN_CHUNK_SIZE,
        PIPE_STREAM_MAX_BLOCK_SIZE,
    },
    stream_tx::MIN_READ_CHUNK,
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

const FILECONTENTS_RANGE: i32 = 0x2;
const CB_RESPONSE_OK: i32 = 0x1;
const CV_POLL_INTERVAL: Duration = Duration::from_millis(50);
/// How long a fresh push stream may stay silent before the peer is assumed not to know
/// `StreamStart` (it drops unknown `Cliprdr` variants without answering) and the list is
/// read by pull instead. Several RTTs of even a satellite link, far below the response
/// timeout; a merely slow sender only costs speed, since pull works against any peer.
const FIRST_BLOCK_TIMEOUT: Duration = if cfg!(test) {
    Duration::from_millis(200)
} else {
    Duration::from_secs(5)
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RxError {
    Stopped,
    Timeout,
    Failed,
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

struct PullSlot {
    stream_id: i32,
    offset: u64,
    requested: u32,
    received: Vec<u8>,
    completed: bool,
    ok: bool,
    sent_at: Instant,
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
    stream_started: Option<Instant>,
    /// Raw bytes granted (initial credits included) and received on the current stream.
    granted_total: u64,
    recv_total: u64,
    /// `(sent_at, granted_total before the grant)` of every grant the sender has not yet
    /// answered. The sender can only pass that byte count once the grant reached it, so the
    /// first block beyond it measures the round trip (see `on_stream_block`).
    credit_marks: VecDeque<(Instant, u64)>,
    done: Option<(u32, String)>, // (list_index, error)
    ctrl: AdaptivePipeCtrl,

    // Fallback pull mode (per clip_data_id that returned fallback_pull = true)
    fallback_clip_data_ids: HashMap<i32, bool>,
    pull_active: bool,
    pull_clip_data_id: i32,
    pull_list_index: u32,
    pull_file_size: u64,
    pull_next_req_offset: u64,
    pull_consume_pos: u64,
    pull_in_flight: usize,
    pull_in_flight_bytes: u64,
    pull_slots: VecDeque<PullSlot>,
    pull_ctrl: AdaptivePipeCtrl,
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
            stream_started: None,
            granted_total: 0,
            recv_total: 0,
            credit_marks: VecDeque::new(),
            done: None,
            ctrl: AdaptivePipeCtrl::new(),
            fallback_clip_data_ids: HashMap::new(),
            pull_active: false,
            pull_clip_data_id: 0,
            pull_list_index: 0,
            pull_file_size: 0,
            pull_next_req_offset: 0,
            pull_consume_pos: 0,
            pull_in_flight: 0,
            pull_in_flight_bytes: 0,
            pull_slots: VecDeque::new(),
            pull_ctrl: AdaptivePipeCtrl::new(),
        }
    }
}

impl ConnRxState {
    fn reset_push(&mut self) {
        self.active = false;
        self.queue.clear();
        self.buffered_raw_bytes = 0;
        self.in_flight_credits = 0;
        self.stream_started = None;
        self.granted_total = 0;
        self.recv_total = 0;
        self.credit_marks.clear();
        self.done = None;
        self.ctrl.reset();
    }

    fn reset_pull(&mut self) {
        self.pull_active = false;
        self.pull_slots.clear();
        self.pull_in_flight = 0;
        self.pull_in_flight_bytes = 0;
        self.pull_next_req_offset = 0;
        self.pull_consume_pos = 0;
        self.pull_ctrl.reset();
    }

    fn is_fallback(&self, clip_data_id: i32) -> bool {
        self.fallback_clip_data_ids
            .get(&clip_data_id)
            .copied()
            .unwrap_or(false)
    }

    fn has_or_expects(&self, clip_data_id: i32, list_index: u32, offset: u64) -> bool {
        if !self.active || self.clip_data_id != clip_data_id {
            return false;
        }
        if let Some(front) = self.queue.front() {
            if front.list_index == list_index
                && offset >= front.offset + front.consumed as u64
                && offset < front.offset + front.raw_len as u64
            {
                return true;
            }
            if front.list_index < list_index {
                return self
                    .queue
                    .iter()
                    .any(|b| b.list_index == list_index && offset >= b.offset && offset < b.offset + b.raw_len as u64);
            }
            if front.list_index == list_index && offset == front.offset && front.raw_len == 0 {
                return true;
            }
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
        let fallback = {
            let st = entry.0.lock().unwrap();
            st.is_fallback(clip_data_id)
        };
        if fallback {
            return self.read_fallback_pull(
                &entry,
                clip_data_id,
                list_index,
                offset,
                file_size,
                dst,
                timeout,
                is_stopped,
                emit,
            );
        }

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
                st.stream_started = Some(Instant::now());
                st.granted_total = init_credits as u64;
                st.credit_marks.push_back((Instant::now(), 0));
                start_msg = Some(ClipboardFile::StreamStart {
                    stream_id,
                    list_index,
                    offset,
                    have_clip_data_id: true,
                    clip_data_id,
                    initial_credits: init_credits,
                    block_size,
                });
            }
        }

        if let Some(old_id) = cancel_old {
            let _ = emit(ClipboardFile::StreamCancel { stream_id: old_id });
        }
        if let Some(msg) = start_msg {
            emit(msg).map_err(|_| RxError::Failed)?;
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
                if st.is_fallback(clip_data_id) {
                    drop(st);
                    let written = self.read_fallback_pull(
                        &entry,
                        clip_data_id,
                        list_index,
                        cur_offset,
                        file_size,
                        &mut dst[total..],
                        timeout,
                        is_stopped,
                        emit,
                    )?;
                    return Ok(total + written);
                }
                // Nothing at all came back for a fresh stream: the peer does not speak push
                // streams. Pull from here on, which every peer serves.
                if st.recv_total == 0
                    && st.queue.is_empty()
                    && st.done.is_none()
                    && st.active
                    && st.stream_started.map_or(false, |t| t.elapsed() >= FIRST_BLOCK_TIMEOUT)
                {
                    let stream_id = st.stream_id;
                    st.fallback_clip_data_ids.insert(clip_data_id, true);
                    st.reset_push();
                    drop(st);
                    let _ = emit(ClipboardFile::StreamCancel { stream_id });
                    let written = self.read_fallback_pull(
                        &entry,
                        clip_data_id,
                        list_index,
                        cur_offset,
                        file_size,
                        &mut dst[total..],
                        timeout,
                        is_stopped,
                        emit,
                    )?;
                    return Ok(total + written);
                }
                // Disconnect (cancel_conn) clears `active` and wakes this condvar so the OS
                // copy dialog (Explorer IStream / FUSE / Finder) fails cleanly and
                // immediately instead of hanging until the 30 s response timeout.
                if !st.active {
                    return Err(RxError::Failed);
                }
                if !st.queue.is_empty() {
                    break;
                }
                if st.done.is_some() {
                    // Either the sender failed, or it ended the list while this file is
                    // still incomplete (it was shorter than announced): never report the
                    // latter as a short read, which the OS would take as the end of file.
                    st.reset_push();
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

            if blk.raw_len == 0 {
                // An empty block ends a zero-length file; this file is not (cur_offset <
                // file_size), so the sender's copy is shorter than announced.
                return Err(abort_push(&entry, emit));
            }

            if blk.decoded.is_none() {
                match decode_block_payload(&blk.data, blk.compressed) {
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
                        st.in_flight_credits = st.in_flight_credits.saturating_add(add as u64);
                        let before = st.granted_total;
                        st.credit_marks.push_back((Instant::now(), before));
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
    fn read_fallback_pull(
        &self,
        entry: &Arc<(Mutex<ConnRxState>, Condvar)>,
        clip_data_id: i32,
        list_index: u32,
        offset: u64,
        file_size: u64,
        dst: &mut [u8],
        timeout: Duration,
        is_stopped: &dyn Fn() -> bool,
        emit: &dyn Fn(ClipboardFile) -> Result<(), CliprdrError>,
    ) -> Result<usize, RxError> {
        let conn_id = {
            let map = self.conns.lock().unwrap();
            map.iter()
                .find(|(_, v)| Arc::ptr_eq(v, entry))
                .map(|(k, _)| *k)
                .unwrap_or(0)
        };

        let mut total = 0usize;
        let mut cur_offset = offset;

        {
            let mut st = entry.0.lock().unwrap();
            if !st.pull_active
                || st.pull_clip_data_id != clip_data_id
                || st.pull_list_index != list_index
                || st.pull_file_size != file_size
                || st.pull_consume_pos != offset
            {
                st.reset_pull();
                st.pull_active = true;
                st.pull_clip_data_id = clip_data_id;
                st.pull_list_index = list_index;
                st.pull_file_size = file_size;
                st.pull_next_req_offset = offset;
                st.pull_consume_pos = offset;
            }
        }

        let fill = |entry: &Arc<(Mutex<ConnRxState>, Condvar)>| {
            loop {
                let req = {
                    let mut st = entry.0.lock().unwrap();
                    if !st.pull_active
                        || st.pull_next_req_offset >= st.pull_file_size
                        || !st.pull_ctrl.can_issue(
                            st.pull_in_flight,
                            st.pull_in_flight_bytes,
                            st.pull_slots.len(),
                        )
                    {
                        break;
                    }
                    let remaining = st.pull_file_size - st.pull_next_req_offset;
                    let chunk = remaining.min(st.pull_ctrl.chunk_size().max(PIPE_MIN_CHUNK_SIZE) as u64) as u32;
                    let req_offset = st.pull_next_req_offset;
                    let stream_id = (self.alloc_stream_id() & 0x7FFF_FFFF) as i32;
                    let stream_id = if stream_id == 0 { 1 } else { stream_id };
                    st.pull_slots.push_back(PullSlot {
                        stream_id,
                        offset: req_offset,
                        requested: chunk,
                        received: Vec::new(),
                        completed: false,
                        ok: false,
                        sent_at: Instant::now(),
                    });
                    st.pull_in_flight += 1;
                    st.pull_in_flight_bytes += chunk as u64;
                    st.pull_next_req_offset += chunk as u64;
                    (stream_id, req_offset, chunk, st.pull_list_index as i32, st.pull_clip_data_id)
                };

                let (stream_id, req_offset, chunk, list_idx, cid) = req;
                let msg = ClipboardFile::FileContentsRequest {
                    stream_id,
                    list_index: list_idx,
                    dw_flags: FILECONTENTS_RANGE,
                    n_position_low: (req_offset & 0xFFFF_FFFF) as u32 as i32,
                    n_position_high: (req_offset >> 32) as u32 as i32,
                    cb_requested: chunk as i32,
                    have_clip_data_id: true,
                    clip_data_id: cid,
                };
                if emit(msg).is_err() {
                    let mut st = entry.0.lock().unwrap();
                    let req_bytes = if let Some(slot) = st
                        .pull_slots
                        .iter_mut()
                        .find(|s| s.stream_id == stream_id && !s.completed)
                    {
                        slot.completed = true;
                        slot.ok = false;
                        Some(slot.requested as u64)
                    } else {
                        None
                    };
                    if let Some(rb) = req_bytes {
                        st.pull_in_flight = st.pull_in_flight.saturating_sub(1);
                        st.pull_in_flight_bytes = st.pull_in_flight_bytes.saturating_sub(rb);
                    }
                    break;
                }
            }
        };

        let _ = conn_id;
        fill(entry);

        while total < dst.len() && cur_offset < file_size {
            let mut st = entry.0.lock().unwrap();
            if st.pull_slots.is_empty() {
                if st.pull_next_req_offset >= st.pull_file_size {
                    break;
                }
                drop(st);
                fill(entry);
                st = entry.0.lock().unwrap();
                if st.pull_slots.is_empty() {
                    break;
                }
            }
            let wait_start = Instant::now();
            while !st.pull_slots.front().map(|s| s.completed).unwrap_or(true) {
                if is_stopped() {
                    st.reset_pull();
                    return Err(RxError::Stopped);
                }
                if !st.pull_active {
                    return Err(RxError::Failed);
                }
                if wait_start.elapsed() >= timeout {
                    st.reset_pull();
                    return Err(RxError::Timeout);
                }
                let (guard, _) = entry.1.wait_timeout(st, CV_POLL_INTERVAL).unwrap();
                st = guard;
            }
            let copy_res = st.pull_slots.front().map(|head| {
                if !head.ok {
                    return Err(());
                }
                let slot_consumed = cur_offset.saturating_sub(head.offset) as usize;
                let avail = head.received.len().saturating_sub(slot_consumed);
                let need = dst.len() - total;
                let to_copy = avail.min(need);
                if to_copy > 0 {
                    dst[total..total + to_copy]
                        .copy_from_slice(&head.received[slot_consumed..slot_consumed + to_copy]);
                }
                let finished_slot = slot_consumed + to_copy >= head.received.len();
                let short_read = head.received.len() < head.requested as usize;
                Ok((to_copy, finished_slot, short_read))
            });
            match copy_res {
                Some(Err(())) => {
                    st.reset_pull();
                    return Err(RxError::Failed);
                }
                Some(Ok((to_copy, finished_slot, short_read))) => {
                    total += to_copy;
                    cur_offset += to_copy as u64;
                    st.pull_consume_pos += to_copy as u64;
                    if finished_slot {
                        st.pull_slots.pop_front();
                        drop(st);
                        fill(entry);
                        if short_read {
                            break;
                        }
                    }
                }
                None => {}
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
        if !st.active || st.stream_id != stream_id {
            return;
        }
        // The sender only ever sends what it was granted (it may overshoot by one minimum
        // read), contiguously, and a block carries exactly the bytes it announces. Anything
        // else is a broken or hostile peer: stop buffering instead of growing without bound.
        let contiguous = (list_index == st.next_expected_index
            && offset == st.next_expected_offset)
            || (list_index > st.next_expected_index && offset == 0);
        let len_ok = if compressed {
            data.len() <= raw_len as usize
        } else {
            data.len() == raw_len as usize
        };
        let within_credit = raw_len <= PIPE_STREAM_MAX_BLOCK_SIZE
            && (raw_len as u64)
                <= st.in_flight_credits.saturating_add(MIN_READ_CHUNK as u64);
        if !(contiguous && len_ok && within_credit) {
            st.done = Some((list_index, "clipboard stream protocol violation".to_owned()));
            entry.1.notify_all();
            return;
        }
        // The RTT is the time from a credit grant to the first byte beyond what was granted
        // before it: the sender could not send that byte earlier. Sampling per block instead
        // would time the gap between blocks, which hides queuing behind a slow link. The
        // sender may overshoot a grant by one minimum read, so require more than that.
        st.recv_total = st.recv_total.saturating_add(raw_len as u64);
        let mut answered: Option<Instant> = None;
        while let Some(&(sent_at, before)) = st.credit_marks.front() {
            if st.recv_total > before.saturating_add(MIN_READ_CHUNK as u64) {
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
        list_index: u32,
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
            let cid = st.clip_data_id;
            st.fallback_clip_data_ids.insert(cid, true);
            st.reset_push();
        } else {
            st.done = Some((list_index, error));
        }
        entry.1.notify_all();
    }

    pub fn on_file_contents_response(
        &self,
        conn_id: i32,
        msg_flags: i32,
        stream_id: i32,
        requested_data: Vec<u8>,
    ) -> bool {
        let Some(entry) = self.get_conn(conn_id) else {
            return false;
        };
        let mut st = entry.0.lock().unwrap();
        let Some(idx) = st
            .pull_slots
            .iter()
            .position(|s| s.stream_id == stream_id && !s.completed)
        else {
            return false;
        };
        let req_bytes = st.pull_slots[idx].requested as u64;
        let rtt_us = st.pull_slots[idx].sent_at.elapsed().as_micros() as u64;
        st.pull_in_flight = st.pull_in_flight.saturating_sub(1);
        st.pull_in_flight_bytes = st.pull_in_flight_bytes.saturating_sub(req_bytes);
        if msg_flags == CB_RESPONSE_OK && requested_data.len() <= req_bytes as usize {
            st.pull_ctrl.on_response(rtt_us);
            st.pull_slots[idx].received = requested_data;
            st.pull_slots[idx].ok = true;
        } else {
            st.pull_slots[idx].ok = false;
        }
        st.pull_slots[idx].completed = true;
        if st.pull_slots.len() > PIPE_MAX_SLOTS {
            // Bounded by can_issue.
        }
        entry.1.notify_all();
        true
    }

    pub fn abort_stream(&self, conn_id: i32) -> Option<u32> {
        let entry = self.get_conn(conn_id)?;
        let mut st = entry.0.lock().unwrap();
        let stream_id = st.active.then_some(st.stream_id);
        st.reset_push();
        entry.1.notify_all();
        stream_id
    }

    pub fn cancel_conn(&self, conn_id: i32) {
        let entry = self.conns.lock().unwrap().remove(&conn_id);
        if let Some(e) = entry {
            let mut st = e.0.lock().unwrap();
            st.reset_push();
            st.reset_pull();
            e.1.notify_all();
        }
    }

    pub fn reset_all(&self) {
        let entries: Vec<_> = self.conns.lock().unwrap().drain().map(|(_, v)| v).collect();
        for e in entries {
            let mut st = e.0.lock().unwrap();
            st.reset_push();
            st.reset_pull();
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

pub fn reset_all() {
    GLOBAL_RX.reset_all();
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stream_tx::{ClipFileListResolver, ClipStreamManager, ResolvedStreamFile, StreamStartReq};
    use std::path::PathBuf;
    use std::sync::atomic::AtomicUsize;

    struct TestResolver {
        files: Vec<(PathBuf, String, u64)>,
    }

    impl ClipFileListResolver for TestResolver {
        fn resolve(
            &self,
            _conn_id: i32,
            _have_clip_data_id: bool,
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
        let tx_mgr = Arc::new(ClipStreamManager::new());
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
                        have_clip_data_id,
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
                                have_clip_data_id,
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
                                        ..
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
                                        list_index,
                                        error,
                                        fallback_pull,
                                    } => rx_clone.on_stream_done(
                                        1,
                                        stream_id,
                                        list_index,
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
    fn fallback_pull_activates_on_stream_done_flag() {
        let rx = Arc::new(ClipStreamReceiver::new());
        let payload = b"virtual OLE stream bytes".to_vec();
        let payload_clone = payload.clone();
        let rx_clone = Arc::clone(&rx);
        let emit = move |msg: ClipboardFile| -> Result<(), CliprdrError> {
            match msg {
                ClipboardFile::StreamStart { stream_id, .. } => {
                    rx_clone.on_stream_done(7, stream_id, 0, String::new(), true);
                }
                ClipboardFile::FileContentsRequest {
                    stream_id,
                    n_position_low,
                    cb_requested,
                    ..
                } => {
                    let off = n_position_low as u32 as usize;
                    let end = (off + cb_requested as usize).min(payload_clone.len());
                    let data = payload_clone[off..end].to_vec();
                    let matched = rx_clone.on_file_contents_response(7, CB_RESPONSE_OK, stream_id, data);
                    assert!(matched);
                }
                _ => {}
            }
            Ok(())
        };

        let mut dst = vec![0u8; payload.len()];
        let n = rx
            .read(7, 55, 0, 0, payload.len() as u64, &mut dst, Duration::from_secs(2), &|| false, &emit)
            .unwrap();
        assert_eq!(&dst[..n], &payload[..]);
    }

    #[test]
    fn backward_seek_cancels_previous_stream_and_restarts() {
        let data: Vec<u8> = (0u8..=255).cycle().take(256 * 1024).collect();
        let p = write_tmp("seek.bin", &data);
        let resolver: Arc<dyn ClipFileListResolver> = Arc::new(TestResolver {
            files: vec![(p.clone(), "seek.bin".into(), data.len() as u64)],
        });
        let tx_mgr = Arc::new(ClipStreamManager::new());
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
                        have_clip_data_id,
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
                                have_clip_data_id,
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
                                        ..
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
                                        list_index,
                                        error,
                                        fallback_pull,
                                    } => rx_clone.on_stream_done(
                                        10,
                                        stream_id,
                                        list_index,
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
    fn burst_blocks_only_sample_rtt_once_per_credit() {
        let rx = Arc::new(ClipStreamReceiver::new());
        let entry = rx.get_or_create_conn(91);
        {
            let mut st = entry.0.lock().unwrap();
            st.active = true;
            st.stream_id = 42;
            st.in_flight_credits = 1024 * 1024;
            st.granted_total = 1024 * 1024;
            st.credit_marks.push_back((Instant::now(), 0));
        }
        // Within the sender's overshoot of the grant: not an answer yet.
        rx.on_stream_block(91, 42, 0, 0, 1024, vec![1u8; 1024], false);
        assert_eq!(entry.0.lock().unwrap().credit_marks.len(), 1);
        // Beyond it: one sample, however many marks it answers.
        let big = MIN_READ_CHUNK as u32;
        rx.on_stream_block(91, 42, 0, 1024, big, vec![2u8; big as usize], false);
        assert!(entry.0.lock().unwrap().credit_marks.is_empty());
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
    }

    #[test]
    fn silent_peer_falls_back_to_pull() {
        let rx = ClipStreamReceiver::new();
        let sent = Mutex::new(Vec::new());
        let emit = |m: ClipboardFile| {
            sent.lock().unwrap().push(m);
            Ok(())
        };
        let mut buf = vec![0u8; 4096];
        // The peer never answers anything: push times out quickly, pull then times out.
        let res = rx.read(
            95,
            5,
            0,
            0,
            1024 * 1024,
            &mut buf,
            Duration::from_millis(600),
            &|| false,
            &emit,
        );
        assert_eq!(res, Err(RxError::Timeout));
        let sent = sent.lock().unwrap();
        assert!(matches!(sent[0], ClipboardFile::StreamStart { .. }));
        assert!(matches!(sent[1], ClipboardFile::StreamCancel { .. }));
        assert!(sent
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
}