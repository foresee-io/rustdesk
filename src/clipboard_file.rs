use clipboard::ClipboardFile;
use base::message_proto::*;

pub fn clip_2_msg(clip: ClipboardFile) -> Message {
    match clip {
        ClipboardFile::NotifyCallback {
            r#type,
            title,
            text,
        } => Message {
            union: Some(message::Union::MessageBox(MessageBox {
                msgtype: r#type,
                title,
                text,
                link: "".to_string(),
                ..Default::default()
            })),
            ..Default::default()
        },
        ClipboardFile::MonitorReady => Message {
            union: Some(message::Union::Cliprdr(Cliprdr {
                union: Some(cliprdr::Union::Ready(CliprdrMonitorReady {
                    ..Default::default()
                })),
                ..Default::default()
            })),
            ..Default::default()
        },
        ClipboardFile::FormatList { format_list } => {
            let mut formats: Vec<CliprdrFormat> = Vec::new();
            for v in format_list.iter() {
                formats.push(CliprdrFormat {
                    id: v.0,
                    format: v.1.clone(),
                    ..Default::default()
                });
            }
            Message {
                union: Some(message::Union::Cliprdr(Cliprdr {
                    union: Some(cliprdr::Union::FormatList(CliprdrServerFormatList {
                        formats,
                        stream: cfg!(any(target_os = "windows", feature = "unix-file-copy-paste")),
                        ..Default::default()
                    })),
                    ..Default::default()
                })),
                ..Default::default()
            }
        }
        ClipboardFile::FormatListResponse { msg_flags } => Message {
            union: Some(message::Union::Cliprdr(Cliprdr {
                union: Some(cliprdr::Union::FormatListResponse(
                    CliprdrServerFormatListResponse {
                        msg_flags,
                        ..Default::default()
                    },
                )),
                ..Default::default()
            })),
            ..Default::default()
        },
        ClipboardFile::FormatDataRequest {
            requested_format_id,
        } => Message {
            union: Some(message::Union::Cliprdr(Cliprdr {
                union: Some(cliprdr::Union::FormatDataRequest(
                    CliprdrServerFormatDataRequest {
                        requested_format_id,
                        ..Default::default()
                    },
                )),
                ..Default::default()
            })),
            ..Default::default()
        },
        ClipboardFile::FormatDataResponse {
            msg_flags,
            format_data,
        } => Message {
            union: Some(message::Union::Cliprdr(Cliprdr {
                union: Some(cliprdr::Union::FormatDataResponse(
                    CliprdrServerFormatDataResponse {
                        msg_flags,
                        format_data: format_data.into(),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            })),
            ..Default::default()
        },
        ClipboardFile::FileContentsRequest {
            stream_id,
            list_index,
            dw_flags,
            n_position_low,
            n_position_high,
            cb_requested,
            have_clip_data_id,
            clip_data_id,
        } => Message {
            union: Some(message::Union::Cliprdr(Cliprdr {
                union: Some(cliprdr::Union::FileContentsRequest(
                    CliprdrFileContentsRequest {
                        stream_id,
                        list_index,
                        dw_flags,
                        n_position_low,
                        n_position_high,
                        cb_requested,
                        have_clip_data_id,
                        clip_data_id,
                        ..Default::default()
                    },
                )),
                ..Default::default()
            })),
            ..Default::default()
        },
        ClipboardFile::FileContentsResponse {
            msg_flags,
            stream_id,
            requested_data,
        } => Message {
            union: Some(message::Union::Cliprdr(Cliprdr {
                union: Some(cliprdr::Union::FileContentsResponse(
                    CliprdrFileContentsResponse {
                        msg_flags,
                        stream_id,
                        requested_data: requested_data.into(),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            })),
            ..Default::default()
        },
        ClipboardFile::TryEmpty => Message {
            union: Some(message::Union::Cliprdr(Cliprdr {
                union: Some(cliprdr::Union::TryEmpty(CliprdrTryEmpty {
                    ..Default::default()
                })),
                ..Default::default()
            })),
            ..Default::default()
        },
        ClipboardFile::Files { files } => {
            let files = files
                .iter()
                .filter_map(|(f, s)| {
                    if *s == 0 {
                        if let Ok(meta) = std::fs::metadata(f) {
                            Some(CliprdrFile {
                                name: f.to_owned(),
                                size: meta.len(),
                                ..Default::default()
                            })
                        } else {
                            None
                        }
                    } else {
                        Some(CliprdrFile {
                            name: f.to_owned(),
                            size: *s,
                            ..Default::default()
                        })
                    }
                })
                .collect::<Vec<_>>();
            Message {
                union: Some(message::Union::Cliprdr(Cliprdr {
                    union: Some(cliprdr::Union::Files(CliprdrFiles {
                        files,
                        ..Default::default()
                    })),
                    ..Default::default()
                })),
                ..Default::default()
            }
        }
        ClipboardFile::StreamStart {
            stream_id,
            list_index,
            offset,
            have_clip_data_id,
            clip_data_id,
            initial_credits,
            block_size,
        } => Message {
            union: Some(message::Union::Cliprdr(Cliprdr {
                union: Some(cliprdr::Union::StreamStart(CliprdrStreamStart {
                    stream_id,
                    list_index,
                    offset,
                    have_clip_data_id,
                    clip_data_id,
                    initial_credits,
                    block_size,
                    ..Default::default()
                })),
                ..Default::default()
            })),
            ..Default::default()
        },
        ClipboardFile::StreamCredit {
            stream_id,
            add_bytes,
            block_size,
        } => Message {
            union: Some(message::Union::Cliprdr(Cliprdr {
                union: Some(cliprdr::Union::StreamCredit(CliprdrStreamCredit {
                    stream_id,
                    add_bytes,
                    block_size,
                    ..Default::default()
                })),
                ..Default::default()
            })),
            ..Default::default()
        },
        ClipboardFile::StreamCancel { stream_id } => Message {
            union: Some(message::Union::Cliprdr(Cliprdr {
                union: Some(cliprdr::Union::StreamCancel(CliprdrStreamCancel {
                    stream_id,
                    ..Default::default()
                })),
                ..Default::default()
            })),
            ..Default::default()
        },
        ClipboardFile::StreamBlock {
            stream_id,
            list_index,
            offset,
            raw_len,
            data,
            compressed,
            blk_id,
        } => Message {
            union: Some(message::Union::Cliprdr(Cliprdr {
                union: Some(cliprdr::Union::StreamBlock(CliprdrStreamBlock {
                    stream_id,
                    list_index,
                    offset,
                    raw_len,
                    block: hbb_common::protobuf::MessageField::some(FileTransferBlock {
                        data: data.into(),
                        compressed,
                        blk_id,
                        ..Default::default()
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            })),
            ..Default::default()
        },
        ClipboardFile::StreamDone {
            stream_id,
            list_index,
            error,
            fallback_pull,
        } => Message {
            union: Some(message::Union::Cliprdr(Cliprdr {
                union: Some(cliprdr::Union::StreamDone(CliprdrStreamDone {
                    stream_id,
                    list_index,
                    error,
                    fallback_pull,
                    ..Default::default()
                })),
                ..Default::default()
            })),
            ..Default::default()
        },
    }
}

pub fn msg_2_clip(msg: Cliprdr) -> Option<ClipboardFile> {
    match msg.union {
        Some(cliprdr::Union::Ready(_)) => Some(ClipboardFile::MonitorReady),
        Some(cliprdr::Union::FormatList(data)) => {
            let mut format_list: Vec<(i32, String)> = Vec::new();
            for v in data.formats.iter() {
                format_list.push((v.id, v.format.clone()));
            }
            Some(ClipboardFile::FormatList { format_list })
        }
        Some(cliprdr::Union::FormatListResponse(data)) => Some(ClipboardFile::FormatListResponse {
            msg_flags: data.msg_flags,
        }),
        Some(cliprdr::Union::FormatDataRequest(data)) => Some(ClipboardFile::FormatDataRequest {
            requested_format_id: data.requested_format_id,
        }),
        Some(cliprdr::Union::FormatDataResponse(data)) => Some(ClipboardFile::FormatDataResponse {
            msg_flags: data.msg_flags,
            format_data: data.format_data.into(),
        }),
        Some(cliprdr::Union::FileContentsRequest(data)) => {
            Some(ClipboardFile::FileContentsRequest {
                stream_id: data.stream_id,
                list_index: data.list_index,
                dw_flags: data.dw_flags,
                n_position_low: data.n_position_low,
                n_position_high: data.n_position_high,
                cb_requested: data.cb_requested,
                have_clip_data_id: data.have_clip_data_id,
                clip_data_id: data.clip_data_id,
            })
        }
        Some(cliprdr::Union::FileContentsResponse(data)) => {
            Some(ClipboardFile::FileContentsResponse {
                msg_flags: data.msg_flags,
                stream_id: data.stream_id,
                requested_data: data.requested_data.into(),
            })
        }
        Some(cliprdr::Union::TryEmpty(_)) => Some(ClipboardFile::TryEmpty),
        Some(cliprdr::Union::StreamStart(data)) => Some(ClipboardFile::StreamStart {
            stream_id: data.stream_id,
            list_index: data.list_index,
            offset: data.offset,
            have_clip_data_id: data.have_clip_data_id,
            clip_data_id: data.clip_data_id,
            initial_credits: data.initial_credits,
            block_size: data.block_size,
        }),
        Some(cliprdr::Union::StreamCredit(data)) => Some(ClipboardFile::StreamCredit {
            stream_id: data.stream_id,
            add_bytes: data.add_bytes,
            block_size: data.block_size,
        }),
        Some(cliprdr::Union::StreamCancel(data)) => Some(ClipboardFile::StreamCancel {
            stream_id: data.stream_id,
        }),
        Some(cliprdr::Union::StreamBlock(data)) => {
            let blk = data.block.into_option().unwrap_or_default();
            Some(ClipboardFile::StreamBlock {
                stream_id: data.stream_id,
                list_index: data.list_index,
                offset: data.offset,
                raw_len: data.raw_len,
                data: blk.data.into(),
                compressed: blk.compressed,
                blk_id: blk.blk_id,
            })
        }
        Some(cliprdr::Union::StreamDone(data)) => Some(ClipboardFile::StreamDone {
            stream_id: data.stream_id,
            list_index: data.list_index,
            error: data.error,
            fallback_pull: data.fallback_pull,
        }),
        _ => None,
    }
}

/// Windows receivers before 1.3.8 never read the size of a descriptor that has FD_FILESIZE set
/// and paste it as an empty file. Without the flag they ask for each size, as they did before
/// the sender started setting it.
#[cfg(any(target_os = "windows", test))]
pub fn clear_file_size_flags_for_old_peer(clip: ClipboardFile, peer_version: i64) -> ClipboardFile {
    const FD_FILESIZE: u32 = 0x40;
    // sizeof(FILEDESCRIPTORW); a FILEGROUPDESCRIPTORW is a u32 count followed by them.
    const FILE_DESCRIPTOR_SIZE: usize = 592;
    match clip {
        ClipboardFile::FormatDataResponse {
            msg_flags,
            mut format_data,
        } if peer_version < hbb_common::get_version_number("1.3.8") => {
            let n = format_data.len().saturating_sub(4);
            if n > 0
                && n % FILE_DESCRIPTOR_SIZE == 0
                && format_data[..4] == ((n / FILE_DESCRIPTOR_SIZE) as u32).to_le_bytes()
            {
                for fd in format_data[4..].chunks_exact_mut(FILE_DESCRIPTOR_SIZE) {
                    let flags = u32::from_le_bytes([fd[0], fd[1], fd[2], fd[3]]) & !FD_FILESIZE;
                    fd[..4].copy_from_slice(&flags.to_le_bytes());
                }
            }
            ClipboardFile::FormatDataResponse {
                msg_flags,
                format_data,
            }
        }
        clip => clip,
    }
}

/// The stream capability announced by the source in a FormatList; None for other messages.
/// The receiver selects the transfer path of this copy with it.
pub fn format_list_stream_flag(msg: &Cliprdr) -> Option<bool> {
    match &msg.union {
        Some(cliprdr::Union::FormatList(list)) => Some(list.stream),
        _ => None,
    }
}

pub fn is_file_data_request(msg: &Cliprdr) -> bool {
    matches!(
        msg.union,
        Some(cliprdr::Union::FormatDataRequest(_))
            | Some(cliprdr::Union::FileContentsRequest(_))
            | Some(cliprdr::Union::StreamStart(_))
            | Some(cliprdr::Union::StreamCredit(_))
    )
}

#[cfg(feature = "unix-file-copy-paste")]
pub mod unix_file_clip {
    use super::*;
    #[cfg(target_os = "linux")]
    use crate::clipboard::update_clipboard_files;
    use crate::clipboard::{try_empty_clipboard_files, ClipboardSide};
    #[cfg(target_os = "linux")]
    use clipboard::platform::unix::fuse;
    use clipboard::platform::unix::{
        get_local_format, serv_files, FILECONTENTS_FORMAT_ID, FILECONTENTS_FORMAT_NAME,
        FILEDESCRIPTORW_FORMAT_NAME, FILEDESCRIPTOR_FORMAT_ID,
    };
    use hbb_common::log;
    use std::sync::{Arc, Mutex};

    lazy_static::lazy_static! {
        static ref CLIPBOARD_CTX: Arc<Mutex<Option<crate::clipboard::ClipboardContext>>> = Arc::new(Mutex::new(None));
    }

    pub fn get_format_list() -> ClipboardFile {
        let fd_format_name = get_local_format(FILEDESCRIPTOR_FORMAT_ID)
            .unwrap_or(FILEDESCRIPTORW_FORMAT_NAME.to_string());
        let fc_format_name = get_local_format(FILECONTENTS_FORMAT_ID)
            .unwrap_or(FILECONTENTS_FORMAT_NAME.to_string());
        ClipboardFile::FormatList {
            format_list: vec![
                (FILEDESCRIPTOR_FORMAT_ID, fd_format_name),
                (FILECONTENTS_FORMAT_ID, fc_format_name),
            ],
        }
    }

    #[inline]
    fn msg_resp_format_data_failure() -> Message {
        clip_2_msg(ClipboardFile::FormatDataResponse {
            msg_flags: 0x2,
            format_data: vec![],
        })
    }

    #[inline]
    fn resp_file_contents_fail(stream_id: i32) -> Message {
        clip_2_msg(ClipboardFile::FileContentsResponse {
            msg_flags: 0x2,
            stream_id,
            requested_data: vec![],
        })
    }

    pub fn serve_clip_messages(
        side: ClipboardSide,
        clip: ClipboardFile,
        conn_id: i32,
    ) -> Vec<Message> {
        log::debug!("got clipfile from client peer");
        match clip {
            ClipboardFile::MonitorReady => {
                log::debug!("client is ready for clipboard");
            }
            ClipboardFile::FormatList { format_list } => {
                if !format_list
                    .iter()
                    .find(|(_, name)| name == FILECONTENTS_FORMAT_NAME)
                    .map(|(id, _)| *id)
                    .is_some()
                {
                    log::error!("no file contents format found");
                    return vec![];
                };
                let Some(file_descriptor_id) = format_list
                    .iter()
                    .find(|(_, name)| name == FILEDESCRIPTORW_FORMAT_NAME)
                    .map(|(id, _)| *id)
                else {
                    log::error!("no file descriptor format found");
                    return vec![];
                };
                // sync file system from peer
                let data = ClipboardFile::FormatDataRequest {
                    requested_format_id: file_descriptor_id,
                };
                return vec![clip_2_msg(data)];
            }
            ClipboardFile::FormatListResponse {
                msg_flags: _msg_flags,
            } => {}
            ClipboardFile::FormatDataRequest {
                requested_format_id: _requested_format_id,
            } => {
                log::debug!("requested format id: {}", _requested_format_id);
                let format_data = serv_files::get_file_list_pdu(conn_id);
                if !format_data.is_empty() {
                    return vec![clip_2_msg(ClipboardFile::FormatDataResponse {
                        msg_flags: 1,
                        format_data,
                    })];
                }
                // empty file list, send failure message
                return vec![msg_resp_format_data_failure()];
            }
            #[cfg(target_os = "linux")]
            ClipboardFile::FormatDataResponse {
                msg_flags,
                format_data,
            } => {
                log::debug!("format data response: msg_flags: {}", msg_flags);

                if msg_flags != 0x1 {
                    log::error!(
                        "peer reported clipboard format data failure: {}",
                        msg_flags
                    );
                    return vec![];
                }

                log::debug!("parsing file descriptors");
                match fuse::init_fuse_context(side == ClipboardSide::Client) {
                    Ok(()) => match fuse::format_data_response_to_urls(
                        side == ClipboardSide::Client,
                        format_data,
                        conn_id,
                    ) {
                        Ok(files) => {
                            update_clipboard_files(files, side);
                        }
                        Err(e) => {
                            log::error!("failed to parse file descriptors: {:?}", e);
                        }
                    },
                    Err(e) => {
                        log::error!("failed to initialize clipboard FUSE context: {:?}", e);
                    }
                }
            }
            ClipboardFile::FileContentsRequest {
                stream_id,
                list_index,
                dw_flags,
                n_position_low,
                n_position_high,
                cb_requested,
                have_clip_data_id,
                clip_data_id,
            } => {
                log::debug!("file contents request: stream_id: {}, list_index: {}, dw_flags: {}, n_position_low: {}, n_position_high: {}, cb_requested: {}", stream_id, list_index, dw_flags, n_position_low, n_position_high, cb_requested);
                return serv_files::read_file_contents(
                    conn_id,
                    stream_id,
                    list_index,
                    dw_flags,
                    n_position_low,
                    n_position_high,
                    cb_requested,
                    have_clip_data_id.then_some(clip_data_id),
                )
                .into_iter()
                .map(|res| match res {
                    Ok(data) => clip_2_msg(data),
                    Err(e) => {
                        hbb_common::throttled_log!(
                            std::time::Duration::from_secs(5),
                            error,
                            "failed to read file contents: {:?}",
                            e
                        );
                        resp_file_contents_fail(stream_id)
                    }
                })
                .collect::<_>();
            }
            #[cfg(target_os = "linux")]
            ClipboardFile::FileContentsResponse {
                msg_flags,
                stream_id,
                requested_data,
                ..
            } => {
                if clipboard::stream_rx::global().on_file_contents_response(
                    conn_id,
                    msg_flags,
                    stream_id,
                    requested_data.clone(),
                ) {
                    return vec![];
                }
                log::debug!(
                    "file contents response: msg_flags: {}, stream_id: {}",
                    msg_flags,
                    stream_id,
                );
                let response = ClipboardFile::FileContentsResponse {
                    msg_flags,
                    stream_id,
                    requested_data,
                };
                if let Err(e) =
                    fuse::handle_file_content_response(side == ClipboardSide::Client, response)
                {
                    log::error!("failed to handle file contents response: {:?}", e);
                }
            }
            ClipboardFile::StreamStart {
                stream_id,
                list_index,
                offset,
                have_clip_data_id,
                clip_data_id,
                initial_credits,
                block_size,
            } => {
                clipboard::stream_tx::global().start_stream(
                    conn_id,
                    clipboard::stream_tx::StreamStartReq {
                        stream_id,
                        list_index,
                        offset,
                        have_clip_data_id,
                        clip_data_id,
                        initial_credits,
                        block_size,
                    },
                    serv_files::resolver(),
                    move |out| clipboard::send_data(conn_id, out),
                );
            }
            ClipboardFile::StreamCredit {
                stream_id,
                add_bytes,
                block_size,
            } => {
                clipboard::stream_tx::global().on_credit(conn_id, stream_id, add_bytes, block_size);
            }
            ClipboardFile::StreamCancel { stream_id } => {
                clipboard::stream_tx::global().on_cancel(conn_id, stream_id);
            }
            ClipboardFile::StreamBlock {
                stream_id,
                list_index,
                offset,
                raw_len,
                data,
                compressed,
                ..
            } => {
                clipboard::stream_rx::global().on_stream_block(
                    conn_id,
                    stream_id,
                    list_index,
                    offset,
                    raw_len,
                    data,
                    compressed,
                );
            }
            ClipboardFile::StreamDone {
                stream_id,
                list_index,
                error,
                fallback_pull,
            } => {
                clipboard::stream_rx::global().on_stream_done(
                    conn_id,
                    stream_id,
                    list_index,
                    error,
                    fallback_pull,
                );
            }
            ClipboardFile::NotifyCallback {
                r#type,
                title,
                text,
            } => {
                // unreachable, but still log it
                log::debug!(
                    "notify callback: type: {}, title: {}, text: {}",
                    r#type,
                    title,
                    text
                );
            }
            ClipboardFile::TryEmpty => {
                try_empty_clipboard_files(side, conn_id);
            }
            _ => {
                log::error!("unsupported clipboard file type");
            }
        }
        vec![]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn is_request(clip: ClipboardFile) -> bool {
        match clip_2_msg(clip).union {
            Some(message::Union::Cliprdr(msg)) => is_file_data_request(&msg),
            _ => false,
        }
    }

    #[test]
    fn test_format_list_stream_flag() {
        use hbb_common::protobuf::Message as _;
        // A FormatList from a peer that predates the field decodes to false.
        let old = CliprdrServerFormatList {
            formats: vec![CliprdrFormat::new()],
            ..Default::default()
        };
        let bytes = old.write_to_bytes().unwrap();
        let decoded = CliprdrServerFormatList::parse_from_bytes(&bytes).unwrap();
        assert!(!decoded.stream);
        let mut msg = Cliprdr::new();
        msg.union = Some(cliprdr::Union::FormatList(decoded));
        assert_eq!(format_list_stream_flag(&msg), Some(false));

        // The flag survives encoding and decoding.
        let mut with_stream = CliprdrServerFormatList::new();
        with_stream.stream = true;
        let bytes = with_stream.write_to_bytes().unwrap();
        let decoded = CliprdrServerFormatList::parse_from_bytes(&bytes).unwrap();
        msg.union = Some(cliprdr::Union::FormatList(decoded));
        assert_eq!(format_list_stream_flag(&msg), Some(true));

        // Only a FormatList carries it.
        assert_eq!(format_list_stream_flag(&Cliprdr::new()), None);
    }

    #[test]
    fn test_is_file_data_request() {
        assert!(is_request(ClipboardFile::FormatDataRequest {
            requested_format_id: 0,
        }));
        assert!(is_request(ClipboardFile::FileContentsRequest {
            stream_id: 0,
            list_index: 0,
            dw_flags: 0,
            n_position_low: 0,
            n_position_high: 0,
            cb_requested: 0,
            have_clip_data_id: false,
            clip_data_id: 0,
        }));

        assert!(is_request(ClipboardFile::StreamStart {
            stream_id: 1,
            list_index: 0,
            offset: 0,
            have_clip_data_id: false,
            clip_data_id: 0,
            initial_credits: 1024,
            block_size: 1024,
        }));

        assert!(is_request(ClipboardFile::StreamCredit {
            stream_id: 1,
            add_bytes: 1024,
            block_size: 1024,
        }));

        // Messages that carry the peer's own clipboard files must stay allowed.
        assert!(!is_request(ClipboardFile::MonitorReady));
        assert!(!is_request(ClipboardFile::FormatList {
            format_list: vec![],
        }));
        assert!(!is_request(ClipboardFile::FormatListResponse {
            msg_flags: 0
        }));
        assert!(!is_request(ClipboardFile::FormatDataResponse {
            msg_flags: 0,
            format_data: vec![],
        }));
        assert!(!is_request(ClipboardFile::FileContentsResponse {
            msg_flags: 0,
            stream_id: 0,
            requested_data: vec![],
        }));
        assert!(!is_request(ClipboardFile::TryEmpty));
        assert!(!is_request(ClipboardFile::Files { files: vec![] }));
    }

    #[test]
    fn test_file_size_flag_cleared_for_old_peer() {
        // Two 5-byte files as a 1.5.5 Windows sender describes them.
        const FD_ATTRIBUTES: u32 = 0x04;
        const FD_FILESIZE: u32 = 0x40;
        let mut fgd = 2u32.to_le_bytes().to_vec();
        let mut expected = fgd.clone();
        for _ in 0..2 {
            let mut fd = vec![0u8; 592];
            fd[68..72].copy_from_slice(&5u32.to_le_bytes()); // nFileSizeLow
            fd[..4].copy_from_slice(&FD_ATTRIBUTES.to_le_bytes());
            expected.extend(&fd);
            fd[..4].copy_from_slice(&(FD_ATTRIBUTES | FD_FILESIZE).to_le_bytes());
            fgd.extend(fd);
        }
        let send = |version: &str| {
            let clip = clear_file_size_flags_for_old_peer(
                ClipboardFile::FormatDataResponse {
                    msg_flags: 1,
                    format_data: fgd.clone(),
                },
                hbb_common::get_version_number(version),
            );
            match clip_2_msg(clip).union {
                Some(message::Union::Cliprdr(Cliprdr {
                    union: Some(cliprdr::Union::FormatDataResponse(r)),
                    ..
                })) => r.format_data.to_vec(),
                _ => panic!("not a format data response"),
            }
        };

        assert_eq!(send("1.2.3"), expected);
        assert_eq!(send("1.3.8"), fgd);
    }

    #[test]
    fn test_stream_messages_roundtrip() {
        let cases = vec![
            ClipboardFile::StreamStart {
                stream_id: 1,
                list_index: 2,
                offset: 4096,
                have_clip_data_id: true,
                clip_data_id: 77,
                initial_credits: 1024 * 1024,
                block_size: 128 * 1024,
            },
            ClipboardFile::StreamCredit {
                stream_id: 1,
                add_bytes: 256 * 1024,
                block_size: 256 * 1024,
            },
            ClipboardFile::StreamCancel { stream_id: 1 },
            ClipboardFile::StreamBlock {
                stream_id: 1,
                list_index: 2,
                offset: 4096,
                raw_len: 5,
                data: b"hello".to_vec(),
                compressed: true,
                blk_id: 3,
            },
            ClipboardFile::StreamDone {
                stream_id: 1,
                list_index: 4,
                error: "oops".to_string(),
                fallback_pull: true,
            },
        ];
        for case in cases {
            let msg = clip_2_msg(case);
            let Some(message::Union::Cliprdr(c)) = msg.union else {
                panic!("expected Cliprdr union");
            };
            let decoded = msg_2_clip(c).expect("expected Some(ClipboardFile)");
            assert!(matches!(
                decoded,
                ClipboardFile::StreamStart { .. }
                    | ClipboardFile::StreamCredit { .. }
                    | ClipboardFile::StreamCancel { .. }
                    | ClipboardFile::StreamBlock { .. }
                    | ClipboardFile::StreamDone { .. }
            ));
        }
    }
}
