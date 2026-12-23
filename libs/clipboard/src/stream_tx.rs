//! Platform-independent credit-driven push sender for clipboard file streams.
//!
//! Shares chunk sizing, sequential file open, and zstd block encoding with
//! `base::fs::TransferJob`, while preserving cliprdr list resolution,
//! retired-list integrity checks, and audit events.

use crate::{pipe_ctrl::PIPE_STREAM_MAX_BLOCK_SIZE, ClipboardFile, CliprdrError};
use base::fs::{encode_block_payload, open_file_for_sequential_read, DEFAULT_BLOCK_SIZE};
use hbb_common::lazy_static;
use std::{
    collections::HashMap,
    io::{Read, Seek, SeekFrom},
    path::PathBuf,
    sync::{Arc, Condvar, Mutex},
    time::{Duration, SystemTime},
};

// Disconnects are already cleaned up immediately by `cancel_conn()` and `emit()` errors.
// Keep the idle wait generous so slow-disk stalls or AV scans > 30 s do not kill live transfers.
const IDLE_CREDIT_TIMEOUT: Duration = Duration::from_secs(300);
// Also the most a sender overshoots the credit it holds by (it reads at least this much).
pub const MIN_READ_CHUNK: usize = 64 * 1024;
const MAX_READ_CHUNK: usize = PIPE_STREAM_MAX_BLOCK_SIZE as usize;

pub enum ResolvedStreamFile {
    Disk {
        path: PathBuf,
        name_for_ext: String,
        expected_size: u64,
        /// When `Some`, verify opened handle size & mtime (retired-list integrity check).
        retired_mtime: Option<SystemTime>,
        /// When `Some`, emit `ClipboardFile::Files` audit message on first read at offset 0.
        audit_files: Option<Vec<(String, u64)>>,
    },
    /// Entry is a directory; skip and advance to the next index.
    Directory,
    /// Source does not support direct disk reads (e.g. Windows OLE virtual IStream).
    MustFallbackPull,
    EndOfList,
    Error(String),
}

pub trait ClipFileListResolver: Send + Sync + 'static {
    fn resolve(
        &self,
        conn_id: i32,
        clip_data_id: i32,
        list_index: u32,
        emit_audit: bool,
    ) -> ResolvedStreamFile;
}

#[derive(Debug, Clone)]
pub struct StreamStartReq {
    pub stream_id: u32,
    pub list_index: u32,
    pub offset: u64,
    pub clip_data_id: i32,
    pub initial_credits: u32,
    pub block_size: u32,
}

struct StreamTxState {
    credits: u64,
    block_size: usize,
    cancelled: bool,
}

type StreamTxHandle = Arc<(Mutex<StreamTxState>, Condvar)>;

pub struct ClipStreamManager {
    active: Mutex<HashMap<(i32, u32), StreamTxHandle>>,
}

impl Default for ClipStreamManager {
    fn default() -> Self {
        Self::new()
    }
}

fn clamp_block_size(bs: u32) -> usize {
    if bs == 0 {
        DEFAULT_BLOCK_SIZE
    } else {
        (bs as usize).clamp(MIN_READ_CHUNK, MAX_READ_CHUNK)
    }
}

impl ClipStreamManager {
    pub fn new() -> Self {
        Self {
            active: Mutex::new(HashMap::new()),
        }
    }

    pub fn start_stream<F>(
        self: &Arc<Self>,
        conn_id: i32,
        req: StreamStartReq,
        resolver: Arc<dyn ClipFileListResolver>,
        emit: F,
    ) where
        F: Fn(ClipboardFile) -> Result<(), CliprdrError> + Send + Sync + 'static,
    {
        let handle: StreamTxHandle = Arc::new((
            Mutex::new(StreamTxState {
                credits: req.initial_credits as u64,
                block_size: clamp_block_size(req.block_size),
                cancelled: false,
            }),
            Condvar::new(),
        ));

        let key = (conn_id, req.stream_id);
        // The receiver runs one stream per connection, so a peer cannot pile up sender
        // threads by repeating `StreamStart`: every earlier stream of this connection ends.
        let stale: Vec<StreamTxHandle> = {
            let mut map = self.active.lock().unwrap();
            let keys: Vec<(i32, u32)> = map
                .keys()
                .copied()
                .filter(|(cid, _)| *cid == conn_id)
                .collect();
            let stale = keys.into_iter().filter_map(|k| map.remove(&k)).collect();
            map.insert(key, handle.clone());
            stale
        };
        for old in stale {
            let mut st = old.0.lock().unwrap();
            st.cancelled = true;
            old.1.notify_all();
        }

        let manager = Arc::clone(self);
        let worker_handle = handle.clone();
        let emit = Arc::new(emit);
        let worker_emit = Arc::clone(&emit);
        let stream_id = req.stream_id;
        let thread_name = format!("clip-tx-{}-{}", conn_id, req.stream_id);
        let spawn_res = std::thread::Builder::new().name(thread_name).spawn(move || {
            run_stream_worker(conn_id, req, worker_handle.clone(), resolver, |m| {
                worker_emit(m)
            });
            let mut map = manager.active.lock().unwrap();
            if let Some(cur) = map.get(&key) {
                if Arc::ptr_eq(cur, &worker_handle) {
                    map.remove(&key);
                }
            }
        });
        if spawn_res.is_err() {
            // Never leave the receiver waiting for a stream that will not come.
            let _ = emit(ClipboardFile::StreamDone {
                stream_id,
                error: "clipboard stream: cannot start sender".to_owned(),
                fallback_pull: false,
            });
            let mut map = self.active.lock().unwrap();
            if let Some(cur) = map.get(&key) {
                if Arc::ptr_eq(cur, &handle) {
                    map.remove(&key);
                }
            }
        }
    }

    pub fn on_credit(&self, conn_id: i32, stream_id: u32, add_bytes: u32, block_size: u32) {
        let handle = {
            let map = self.active.lock().unwrap();
            map.get(&(conn_id, stream_id)).cloned()
        };
        if let Some(h) = handle {
            let mut st = h.0.lock().unwrap();
            st.credits = st.credits.saturating_add(add_bytes as u64);
            if block_size > 0 {
                st.block_size = clamp_block_size(block_size);
            }
            h.1.notify_all();
        }
    }

    pub fn on_cancel(&self, conn_id: i32, stream_id: u32) {
        let handle = {
            let mut map = self.active.lock().unwrap();
            map.remove(&(conn_id, stream_id))
        };
        if let Some(h) = handle {
            let mut st = h.0.lock().unwrap();
            st.cancelled = true;
            h.1.notify_all();
        }
    }

    pub fn cancel_conn(&self, conn_id: i32) {
        let removed: Vec<StreamTxHandle> = {
            let mut map = self.active.lock().unwrap();
            let keys: Vec<(i32, u32)> = map
                .keys()
                .copied()
                .filter(|(cid, _)| *cid == conn_id)
                .collect();
            keys.into_iter().filter_map(|k| map.remove(&k)).collect()
        };
        for h in removed {
            let mut st = h.0.lock().unwrap();
            st.cancelled = true;
            h.1.notify_all();
        }
    }
}

/// `Err(true)` when the receiver granted no credit within `IDLE_CREDIT_TIMEOUT`,
/// `Err(false)` when the stream was cancelled.
fn wait_for_credits(handle: &StreamTxHandle) -> Result<(u64, usize), bool> {
    let mut st = handle.0.lock().unwrap();
    while st.credits == 0 && !st.cancelled {
        let (guard, timeout_res) = handle.1.wait_timeout(st, IDLE_CREDIT_TIMEOUT).unwrap();
        st = guard;
        if timeout_res.timed_out() && st.credits == 0 && !st.cancelled {
            st.cancelled = true;
            return Err(true);
        }
    }
    if st.cancelled {
        return Err(false);
    }
    Ok((st.credits, st.block_size))
}

fn deduct_credits(handle: &StreamTxHandle, sent_raw_len: u64) -> bool {
    let mut st = handle.0.lock().unwrap();
    if st.cancelled {
        return false;
    }
    st.credits = st.credits.saturating_sub(sent_raw_len);
    true
}

fn is_cancelled(handle: &StreamTxHandle) -> bool {
    handle.0.lock().unwrap().cancelled
}

fn run_stream_worker<F>(
    conn_id: i32,
    req: StreamStartReq,
    handle: StreamTxHandle,
    resolver: Arc<dyn ClipFileListResolver>,
    emit: F,
) where
    F: Fn(ClipboardFile) -> Result<(), CliprdrError>,
{
    let mut cur_index = req.list_index;
    let mut cur_offset = req.offset;
    let mut audit_emitted = false;

    loop {
        if is_cancelled(&handle) {
            return;
        }
        match resolver.resolve(
            conn_id,
            req.clip_data_id,
            cur_index,
            !audit_emitted && cur_offset == 0,
        ) {
            ResolvedStreamFile::Directory => {
                cur_index = cur_index.saturating_add(1);
                cur_offset = 0;
                continue;
            }
            ResolvedStreamFile::EndOfList => {
                let _ = emit(ClipboardFile::StreamDone {
                    stream_id: req.stream_id,
                    error: String::new(),
                    fallback_pull: false,
                });
                return;
            }
            ResolvedStreamFile::MustFallbackPull => {
                // Always ask for pull, also after some files were pushed: the receiver
                // switches the clipboard list to pull from its current read position,
                // whereas a plain `StreamDone` would read as a clean end of the list and
                // silently truncate the paste.
                hbb_common::log::warn!(
                    "clipboard stream {} (conn {}, clip_data_id {}, index {}) falling back to pull",
                    req.stream_id,
                    conn_id,
                    req.clip_data_id,
                    cur_index
                );
                let _ = emit(ClipboardFile::StreamDone {
                    stream_id: req.stream_id,
                    error: String::new(),
                    fallback_pull: true,
                });
                return;
            }
            ResolvedStreamFile::Error(err) => {
                let _ = emit(ClipboardFile::StreamDone {
                    stream_id: req.stream_id,
                    error: err,
                    fallback_pull: false,
                });
                return;
            }
            ResolvedStreamFile::Disk {
                path,
                name_for_ext,
                expected_size,
                retired_mtime,
                audit_files,
            } => {
                let mut file = match open_file_for_sequential_read(&path) {
                    Ok(f) => f,
                    Err(e) => {
                        let _ = emit(ClipboardFile::StreamDone {
                            stream_id: req.stream_id,
                            error: format!("open {:?} failed: {}", path, e),
                            fallback_pull: false,
                        });
                        return;
                    }
                };
                if let Some(expected_mtime) = retired_mtime {
                    let ok = file
                        .metadata()
                        .ok()
                        .map(|md| {
                            md.len() == expected_size && md.modified().ok() == Some(expected_mtime)
                        })
                        .unwrap_or(false);
                    if !ok {
                        let _ = emit(ClipboardFile::StreamDone {
                            stream_id: req.stream_id,
                            error: format!("file {:?} changed since its list was sent", path),
                            fallback_pull: false,
                        });
                        return;
                    }
                }
                if !audit_emitted && cur_offset == 0 {
                    if let Some(files) = audit_files {
                        if !files.is_empty() {
                            let _ = emit(ClipboardFile::Files { files });
                            audit_emitted = true;
                        }
                    }
                }
                if cur_offset > 0 {
                    if let Err(e) = file.seek(SeekFrom::Start(cur_offset)) {
                        let _ = emit(ClipboardFile::StreamDone {
                            stream_id: req.stream_id,
                            error: format!("seek {:?} failed: {}", path, e),
                            fallback_pull: false,
                        });
                        return;
                    }
                }

                if expected_size == 0 && cur_offset == 0 {
                    if emit(ClipboardFile::StreamBlock {
                        stream_id: req.stream_id,
                        list_index: cur_index,
                        offset: 0,
                        raw_len: 0,
                        data: Vec::new(),
                        compressed: false,
                    })
                    .is_err()
                    {
                        return;
                    }
                    cur_index = cur_index.saturating_add(1);
                    cur_offset = 0;
                    continue;
                }

                loop {
                    let (credits, block_size) = match wait_for_credits(&handle) {
                        Ok(v) => v,
                        Err(timed_out) => {
                            if timed_out {
                                let _ = emit(ClipboardFile::StreamDone {
                                    stream_id: req.stream_id,
                                    error: "clipboard stream: no credit from receiver".to_owned(),
                                    fallback_pull: false,
                                });
                            }
                            return;
                        }
                    };
                    // Never send past the size announced in the file list: the receiver
                    // sizes its reads by it.
                    let remaining = expected_size.saturating_sub(cur_offset);
                    if remaining == 0 {
                        cur_index = cur_index.saturating_add(1);
                        cur_offset = 0;
                        break;
                    }
                    // Never exceed granted credit: overshooting with `saturating_sub` loses
                    // the overdraft whenever a `StreamCredit` arrives before the block reaches
                    // the receiver, letting sender credits drift above receiver `in_flight_credits`.
                    let want = block_size
                        .min(credits.min(usize::MAX as u64) as usize)
                        .min(remaining.min(usize::MAX as u64) as usize);
                    let mut buf = vec![0u8; want];
                    let mut filled = 0usize;
                    while filled < want {
                        match file.read(&mut buf[filled..]) {
                            Ok(0) => break,
                            Ok(n) => filled += n,
                            Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                            Err(e) => {
                                let _ = emit(ClipboardFile::StreamDone {
                                    stream_id: req.stream_id,
                                    error: format!("read {:?} failed: {}", path, e),
                                    fallback_pull: false,
                                });
                                return;
                            }
                        }
                    }
                    if filled == 0 {
                        // EOF before the announced size: the file shrank after it was
                        // listed. Report it instead of letting the paste end short.
                        let _ = emit(ClipboardFile::StreamDone {
                            stream_id: req.stream_id,
                            error: format!("file {:?} is shorter than announced", path),
                            fallback_pull: false,
                        });
                        return;
                    }
                    buf.truncate(filled);
                    let chunk_offset = cur_offset;
                    let raw_len = filled as u32;
                    let (payload, compressed) = encode_block_payload(buf, &name_for_ext);
                    if !deduct_credits(&handle, raw_len as u64) {
                        return;
                    }
                    if emit(ClipboardFile::StreamBlock {
                        stream_id: req.stream_id,
                        list_index: cur_index,
                        offset: chunk_offset,
                        raw_len,
                        data: payload,
                        compressed,
                    })
                    .is_err()
                    {
                        return;
                    }
                    cur_offset = cur_offset.saturating_add(raw_len as u64);
                }
            }
        }
    }
}

lazy_static::lazy_static! {
    static ref GLOBAL_TX: Arc<ClipStreamManager> = Arc::new(ClipStreamManager::new());
}

pub fn global() -> Arc<ClipStreamManager> {
    Arc::clone(&GLOBAL_TX)
}

pub fn cancel_conn(conn_id: i32) {
    GLOBAL_TX.cancel_conn(conn_id);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    struct VecResolver {
        entries: Vec<ResolvedStreamFile>,
    }

    impl ClipFileListResolver for VecResolver {
        fn resolve(
            &self,
            _conn_id: i32,
            _clip_data_id: i32,
            list_index: u32,
            _emit_audit: bool,
        ) -> ResolvedStreamFile {
            match self.entries.get(list_index as usize) {
                None => ResolvedStreamFile::EndOfList,
                Some(ResolvedStreamFile::Directory) => ResolvedStreamFile::Directory,
                Some(ResolvedStreamFile::MustFallbackPull) => ResolvedStreamFile::MustFallbackPull,
                Some(ResolvedStreamFile::EndOfList) => ResolvedStreamFile::EndOfList,
                Some(ResolvedStreamFile::Error(e)) => ResolvedStreamFile::Error(e.clone()),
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
            }
        }
    }

    fn make_tmp_file(tag: &str, data: &[u8]) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "rustdesk_clip_tx_{}_{}",
            tag,
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(tag);
        std::fs::write(&path, data).unwrap();
        path
    }

    #[test]
    fn streams_multi_file_folder_skipping_dirs_and_empty_files() {
        let data1 = vec![b'X'; 200 * 1024];
        let p1 = make_tmp_file("f1.txt", &data1);
        let p_empty = make_tmp_file("empty.txt", &[]);
        let data2 = b"second file content".to_vec();
        let p2 = make_tmp_file("f2.zip", &data2);

        let resolver = Arc::new(VecResolver {
            entries: vec![
                ResolvedStreamFile::Disk {
                    path: p1.clone(),
                    name_for_ext: "f1.txt".into(),
                    expected_size: data1.len() as u64,
                    retired_mtime: None,
                    audit_files: Some(vec![("f1.txt".into(), data1.len() as u64)]),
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
                    name_for_ext: "f2.zip".into(),
                    expected_size: data2.len() as u64,
                    retired_mtime: None,
                    audit_files: None,
                },
            ],
        });

        let (tx, rx) = mpsc::channel();
        let mgr = Arc::new(ClipStreamManager::new());
        mgr.start_stream(
            1,
            StreamStartReq {
                stream_id: 7,
                list_index: 0,
                offset: 0,
                clip_data_id: 42,
                initial_credits: 1024 * 1024,
                block_size: DEFAULT_BLOCK_SIZE as u32,
            },
            resolver,
            move |msg| {
                let _ = tx.send(msg);
                Ok(())
            },
        );

        let mut got_audit = false;
        let mut got_f1 = Vec::new();
        let mut got_empty = false;
        let mut got_f2 = Vec::new();
        let mut got_done = false;
        for msg in rx.iter().take(20) {
            match msg {
                ClipboardFile::Files { .. } => got_audit = true,
                ClipboardFile::StreamBlock {
                    list_index,
                    raw_len,
                    data,
                    compressed,
                    ..
                } => {
                    let dec = base::fs::decode_block_payload(&data, compressed).unwrap();
                    assert_eq!(dec.len() as u32, raw_len);
                    match list_index {
                        0 => got_f1.extend_from_slice(&dec),
                        2 => got_empty = dec.is_empty(),
                        3 => got_f2.extend_from_slice(&dec),
                        other => panic!("unexpected list_index {}", other),
                    }
                }
                ClipboardFile::StreamDone {
                    error,
                    fallback_pull,
                    ..
                } => {
                    assert!(error.is_empty());
                    assert!(!fallback_pull);
                    got_done = true;
                    break;
                }
                _ => {}
            }
        }
        assert!(got_audit);
        assert_eq!(got_f1, data1);
        assert!(got_empty);
        assert_eq!(got_f2, data2);
        assert!(got_done);

        let _ = std::fs::remove_dir_all(p1.parent().unwrap());
        let _ = std::fs::remove_dir_all(p_empty.parent().unwrap());
        let _ = std::fs::remove_dir_all(p2.parent().unwrap());
    }

    #[test]
    fn signals_fallback_pull_for_virtual_stream() {
        let resolver = Arc::new(VecResolver {
            entries: vec![ResolvedStreamFile::MustFallbackPull],
        });
        let (tx, rx) = mpsc::channel();
        let mgr = Arc::new(ClipStreamManager::new());
        mgr.start_stream(
            2,
            StreamStartReq {
                stream_id: 9,
                list_index: 0,
                offset: 0,
                clip_data_id: 1,
                initial_credits: 256 * 1024,
                block_size: 128 * 1024,
            },
            resolver,
            move |msg| {
                let _ = tx.send(msg);
                Ok(())
            },
        );
        match rx.recv_timeout(Duration::from_secs(2)).unwrap() {
            ClipboardFile::StreamDone { fallback_pull, .. } => assert!(fallback_pull),
            other => panic!("expected fallback StreamDone, got {:?}", other),
        }
    }

    #[test]
    fn rejects_retired_file_with_mismatched_mtime() {
        let data = b"changed".to_vec();
        let p = make_tmp_file("retired.bin", &data);
        let resolver = Arc::new(VecResolver {
            entries: vec![ResolvedStreamFile::Disk {
                path: p.clone(),
                name_for_ext: "retired.bin".into(),
                expected_size: data.len() as u64,
                retired_mtime: Some(SystemTime::UNIX_EPOCH),
                audit_files: None,
            }],
        });
        let (tx, rx) = mpsc::channel();
        let mgr = Arc::new(ClipStreamManager::new());
        mgr.start_stream(
            3,
            StreamStartReq {
                stream_id: 11,
                list_index: 0,
                offset: 0,
                clip_data_id: 5,
                initial_credits: 256 * 1024,
                block_size: 128 * 1024,
            },
            resolver,
            move |msg| {
                let _ = tx.send(msg);
                Ok(())
            },
        );
        match rx.recv_timeout(Duration::from_secs(2)).unwrap() {
            ClipboardFile::StreamDone { error, .. } => assert!(error.contains("changed")),
            other => panic!("expected error StreamDone, got {:?}", other),
        }
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    #[test]
    fn pauses_on_zero_credits_and_resumes_when_granted() {
        let data = vec![b'Z'; 300 * 1024];
        let p = make_tmp_file("pause_resume.bin", &data);
        let resolver = Arc::new(VecResolver {
            entries: vec![ResolvedStreamFile::Disk {
                path: p.clone(),
                name_for_ext: "pause_resume.bin".into(),
                expected_size: data.len() as u64,
                retired_mtime: None,
                audit_files: None,
            }],
        });
        let (tx, rx) = mpsc::channel();
        let mgr = Arc::new(ClipStreamManager::new());
        mgr.start_stream(
            4,
            StreamStartReq {
                stream_id: 12,
                list_index: 0,
                offset: 0,
                clip_data_id: 6,
                initial_credits: DEFAULT_BLOCK_SIZE as u32,
                block_size: DEFAULT_BLOCK_SIZE as u32,
            },
            resolver,
            move |msg| {
                let _ = tx.send(msg);
                Ok(())
            },
        );

        let mut received = Vec::new();
        match rx.recv_timeout(Duration::from_secs(2)).unwrap() {
            ClipboardFile::StreamBlock { data: d, compressed, .. } => {
                received.extend_from_slice(&base::fs::decode_block_payload(&d, compressed).unwrap());
            }
            other => panic!("expected first StreamBlock, got {:?}", other),
        }
        assert_eq!(received.len(), DEFAULT_BLOCK_SIZE);
        // Should pause while credits == 0.
        assert!(rx.recv_timeout(Duration::from_millis(50)).is_err());

        mgr.on_credit(4, 12, 256 * 1024, 0);
        for msg in rx.iter().take(10) {
            match msg {
                ClipboardFile::StreamBlock { data: d, compressed, .. } => {
                    received.extend_from_slice(&base::fs::decode_block_payload(&d, compressed).unwrap());
                }
                ClipboardFile::StreamDone { error, .. } => {
                    assert!(error.is_empty());
                    break;
                }
                _ => {}
            }
        }
        assert_eq!(received, data);
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    fn run_one(entries: Vec<ResolvedStreamFile>, conn: i32, sid: u32) -> Vec<ClipboardFile> {
        let (tx, rx) = mpsc::channel();
        let mgr = Arc::new(ClipStreamManager::new());
        mgr.start_stream(
            conn,
            StreamStartReq {
                stream_id: sid,
                list_index: 0,
                offset: 0,
                clip_data_id: 1,
                initial_credits: 4 * 1024 * 1024,
                block_size: 128 * 1024,
            },
            Arc::new(VecResolver { entries }),
            move |msg| {
                let _ = tx.send(msg);
                Ok(())
            },
        );
        let mut out = Vec::new();
        while let Ok(m) = rx.recv_timeout(Duration::from_secs(2)) {
            let done = matches!(m, ClipboardFile::StreamDone { .. });
            out.push(m);
            if done {
                break;
            }
        }
        out
    }

    fn disk(p: &PathBuf, name: &str, size: u64) -> ResolvedStreamFile {
        ResolvedStreamFile::Disk {
            path: p.clone(),
            name_for_ext: name.into(),
            expected_size: size,
            retired_mtime: None,
            audit_files: None,
        }
    }

    #[test]
    fn reports_file_shorter_than_announced() {
        let data = vec![b'S'; 1000];
        let p = make_tmp_file("short.bin", &data);
        let out = run_one(vec![disk(&p, "short.bin", 5000)], 20, 30);
        match out.last().unwrap() {
            ClipboardFile::StreamDone { error, .. } => assert!(error.contains("shorter")),
            other => panic!("expected error StreamDone, got {:?}", other),
        }
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    #[test]
    fn never_sends_past_announced_size() {
        let data = vec![b'G'; 1000];
        let p = make_tmp_file("grown.bin", &data);
        let out = run_one(vec![disk(&p, "grown.bin", 600)], 21, 31);
        let total: u32 = out
            .iter()
            .filter_map(|m| match m {
                ClipboardFile::StreamBlock { raw_len, .. } => Some(*raw_len),
                _ => None,
            })
            .sum();
        assert_eq!(total, 600);
        match out.last().unwrap() {
            ClipboardFile::StreamDone { error, .. } => assert!(error.is_empty()),
            other => panic!("expected StreamDone, got {:?}", other),
        }
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    #[test]
    fn mid_list_virtual_entry_requests_pull() {
        let data = vec![b'F'; 100];
        let p = make_tmp_file("first.bin", &data);
        let out = run_one(
            vec![disk(&p, "first.bin", 100), ResolvedStreamFile::MustFallbackPull],
            22,
            32,
        );
        match out.last().unwrap() {
            ClipboardFile::StreamDone {
                fallback_pull,
                ..
            } => {
                assert!(*fallback_pull);
            }
            other => panic!("expected StreamDone, got {:?}", other),
        }
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    #[test]
    fn never_exceeds_granted_credits() {
        let data = vec![b'C'; 200 * 1024];
        let p = make_tmp_file("credit.bin", &data);
        let (tx, rx) = mpsc::channel();
        let mgr = Arc::new(ClipStreamManager::new());
        // Initial credit is smaller than MIN_READ_CHUNK (64 KiB) to verify the sender
        // does not overshoot granted credit (which drifts against receiver accounting
        // when a credit grant overlaps the block in flight).
        let init_credit = 10_000u32;
        mgr.start_stream(
            23,
            StreamStartReq {
                stream_id: 33,
                list_index: 0,
                offset: 0,
                clip_data_id: 1,
                initial_credits: init_credit,
                block_size: 256 * 1024,
            },
            Arc::new(VecResolver {
                entries: vec![disk(&p, "credit.bin", data.len() as u64)],
            }),
            move |msg| {
                let _ = tx.send(msg);
                Ok(())
            },
        );
        match rx.recv_timeout(Duration::from_secs(2)).unwrap() {
            ClipboardFile::StreamBlock { raw_len, .. } => {
                assert_eq!(raw_len, init_credit);
            }
            other => panic!("expected StreamBlock, got {:?}", other),
        }
        mgr.on_credit(23, 33, 256 * 1024, 256 * 1024);
        match rx.recv_timeout(Duration::from_secs(2)).unwrap() {
            ClipboardFile::StreamBlock { raw_len, .. } => {
                assert_eq!(raw_len as usize, data.len() - init_credit as usize);
            }
            other => panic!("expected StreamBlock, got {:?}", other),
        }
        match rx.recv_timeout(Duration::from_secs(2)).unwrap() {
            ClipboardFile::StreamDone { error, .. } => assert!(error.is_empty()),
            other => panic!("expected StreamDone, got {:?}", other),
        }
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }
}