//! The native file window owns one FIFO and a dedicated worker. Directory
//! scans and writes never run on GPUI or on the connection's Tokio threads.
use std::{
    collections::{HashMap, HashSet},
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, mpsc},
    time::{Duration, Instant, UNIX_EPOCH},
};

use airhand_clipboard::clipfiles::{local_name, receive};
use airhand_link::files::{FileChannel, ManagerEvent, RemoteOffer, SendState};
use airhand_proto::files::{
    FileEntry, FileError, FileKind, MAX_OFFER, MAX_TREE, ManagerMsg as Msg, PAGE, valid_name,
    valid_path,
};
use tokio::sync::oneshot;

use crate::ui::tr;

#[derive(Debug)]
pub enum Action {
    List {
        dir: Vec<String>,
    },
    Create {
        dir: Vec<String>,
        name: String,
    },
    Rename {
        dir: Vec<String>,
        name: String,
        new_name: String,
    },
    Upload {
        dir: Vec<String>,
        paths: Vec<PathBuf>,
    },
    Download {
        dir: Vec<String>,
        names: Vec<String>,
        dest: PathBuf,
    },
}

#[derive(Debug)]
pub enum Event {
    Started {
        id: u64,
    },
    Listed {
        id: u64,
        entries: Vec<FileEntry>,
    },
    Progress {
        id: u64,
        done: u64,
        total: Option<u64>,
    },
    Finished {
        id: u64,
        skipped: u32,
    },
    Cancelled {
        id: u64,
    },
    Failed {
        id: u64,
        reason: String,
    },
}

type Pending = Arc<Mutex<HashMap<u64, oneshot::Sender<()>>>>;

pub struct Client {
    submit: mpsc::SyncSender<(u64, Action, oneshot::Receiver<()>)>,
    pending: Pending,
}

impl Client {
    pub fn start(mut channel: FileChannel) -> (Self, async_channel::Receiver<Event>) {
        let (submit, jobs) = mpsc::sync_channel(128);
        let (events, rx) = async_channel::unbounded();
        let pending = Pending::default();
        let live = pending.clone();
        let result = std::thread::Builder::new()
            .name("file-manager".into())
            .spawn(move || {
                let mut sequence = 0u32;
                while let Ok((id, action, cancel)) = jobs.recv() {
                    if events.is_closed() {
                        break;
                    }
                    let active = || live.lock().unwrap().contains_key(&id);
                    if !active() {
                        let _ = events.try_send(Event::Cancelled { id });
                        continue;
                    }
                    let Some(next) = sequence.checked_add(1) else {
                        break;
                    };
                    sequence = next;
                    let _ = events.try_send(Event::Started { id });
                    let job = Job {
                        id,
                        sequence,
                        channel: &mut channel,
                        events: &events,
                        cancel,
                    };
                    let result = job.run(action, active);
                    let cancelled = live.lock().unwrap().remove(&id).is_none();
                    let event = match result {
                        Ok(event) => event,
                        Err(reason) => {
                            let _ = channel.send(Msg::Cancel { id: sequence });
                            if cancelled {
                                Event::Cancelled { id }
                            } else {
                                Event::Failed { id, reason }
                            }
                        }
                    };
                    let _ = events.try_send(event);
                }
            });
        if let Err(e) = result {
            tracing::warn!("file manager worker: {e}");
        }
        (Self { submit, pending }, rx)
    }

    pub fn submit(&self, id: u64, action: Action) -> bool {
        let mut live = self.pending.lock().unwrap();
        let (tx, rx) = oneshot::channel();
        if live.contains_key(&id) || self.submit.try_send((id, action, rx)).is_err() {
            return false;
        }
        live.insert(id, tx);
        true
    }

    pub fn cancel(&self, id: u64) {
        self.pending.lock().unwrap().remove(&id);
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        // Closing a window also wakes a blocked receive, so partial items
        // can be cleaned up without waiting for the peer.
        self.pending.lock().unwrap().clear();
    }
}

struct Job<'a> {
    id: u64,
    sequence: u32,
    channel: &'a mut FileChannel,
    events: &'a async_channel::Sender<Event>,
    cancel: oneshot::Receiver<()>,
}

fn describe(error: FileError) -> String {
    match error {
        FileError::NotFound => tr(
            "找不到项目，请刷新目录。",
            "Item missing. Refresh the folder.",
        ),
        FileError::Denied => tr(
            "没有访问权限，请检查对方电脑的权限设置。",
            "Access denied. Check permissions on the remote computer.",
        ),
        FileError::Changed | FileError::Expired => tr(
            "文件已改变或选择已失效，请刷新。",
            "The files changed or expired. Refresh the folder.",
        ),
        FileError::TooLarge => tr(
            "超出中转文件大小上限。",
            "The selection exceeds the relay limit.",
        ),
        FileError::Invalid => tr(
            "文件名、目录或选择无效。",
            "Invalid name, folder or selection.",
        ),
        FileError::TooMany => tr(
            "项目过多，请分批选择。",
            "Too many items. Select a smaller batch.",
        ),
        FileError::Busy => tr(
            "对方正忙或已存在同名项目。",
            "The host is busy or the name is in use.",
        ),
        FileError::Closed => tr("文件连接已断开。", "The file session closed."),
        _ => tr(
            "操作失败，请检查权限、可用空间和文件名。",
            "Operation failed. Check permissions, free space and names.",
        ),
    }
    .into()
}

// The host may report a failed save before the next progress sample. In
// that case the sender still has the precise reason its file stream ended.
fn upload_error(remote: FileError, state: Option<SendState>) -> FileError {
    match (remote, state) {
        (FileError::Io, Some(SendState::Failed(cause))) => cause,
        _ => remote,
    }
}

impl Job<'_> {
    fn run(mut self, action: Action, active: impl Fn() -> bool) -> Result<Event, String> {
        use Action::*;
        let id = self.sequence;
        let dir = match &action {
            List { dir }
            | Create { dir, .. }
            | Rename { dir, .. }
            | Upload { dir, .. }
            | Download { dir, .. } => dir,
        };
        if !(dir.is_empty() && matches!(action, List { .. })) && !valid_path(dir) {
            return Err(describe(FileError::Invalid));
        }
        let mut upload = None;
        let request = match &action {
            List { dir } => Msg::List {
                id,
                dir: dir.clone(),
                cursor: 0,
            },
            Create { dir, name } => Msg::Create {
                id,
                dir: dir.clone(),
                name: name.clone(),
            },
            Rename {
                dir,
                name,
                new_name,
            } => Msg::Rename {
                id,
                dir: dir.clone(),
                name: name.clone(),
                new_name: new_name.clone(),
            },
            Download { dir, names, .. } => {
                if names.is_empty()
                    || names.len() > MAX_OFFER
                    || !names.iter().all(|n| valid_name(n))
                {
                    return Err(describe(FileError::Invalid));
                }
                Msg::Download {
                    id,
                    dir: dir.clone(),
                    names: names.clone(),
                }
            }
            Upload { dir, paths } => {
                let grant = self.channel.offer(paths, &active).map_err(describe)?;
                let clip = grant.clip();
                upload = Some(grant);
                Msg::Upload {
                    id,
                    dir: dir.clone(),
                    clip,
                }
            }
        };
        if !active() {
            return Err(describe(FileError::Expired));
        }
        self.channel.send(request).map_err(describe)?;
        let mut offer = None;
        let mut entries = Vec::new();
        let mut seen = HashSet::new();
        let mut last_activity = Instant::now();
        let mut last_bytes = None;
        let rt = self.channel.runtime().clone();
        loop {
            if last_activity.elapsed() > Duration::from_secs(90) {
                return Err(tr("对方响应超时。", "The host did not respond in time.").into());
            }
            if let Some(grant) = &upload {
                let p = grant.progress();
                if let SendState::Failed(e) = p.state {
                    return Err(describe(e));
                }
                if last_bytes != Some(p.bytes) {
                    last_bytes = Some(p.bytes);
                    last_activity = Instant::now();
                    let _ = self.events.try_send(Event::Progress {
                        id: self.id,
                        done: p.bytes,
                        total: p.total,
                    });
                }
            }
            let next = rt.block_on(async {
                tokio::select! {
                    biased;
                    _ = &mut self.cancel => Err(describe(FileError::Expired)),
                    event = self.channel.recv() => event.map(Some).ok_or_else(|| describe(FileError::Closed)),
                    _ = tokio::time::sleep(Duration::from_millis(200)), if upload.is_some() => Ok(None),
                    _ = tokio::time::sleep(Duration::from_secs(90)) => Err(tr("对方响应超时。", "The host did not respond in time.").into()),
                }
            })?;
            let msg = match next {
                None => continue,
                Some(ManagerEvent::Offer(o)) => {
                    offer = Some(o);
                    continue;
                }
                Some(ManagerEvent::Message(msg)) => msg,
            };
            match msg {
                Msg::Listing {
                    id: n,
                    entries: page,
                    next,
                } if n == id => {
                    let List { dir } = &action else {
                        return Err(describe(FileError::Invalid));
                    };
                    if page.len() > PAGE || entries.len() + page.len() > MAX_TREE {
                        return Err(describe(FileError::TooMany));
                    }
                    if page
                        .iter()
                        .any(|e| !valid_entry(e) || !seen.insert(e.name().to_owned()))
                    {
                        return Err(describe(FileError::Invalid));
                    }
                    let previous = entries.len();
                    entries.extend(page);
                    let Some(cursor) = next else {
                        return Ok(Event::Listed {
                            id: self.id,
                            entries,
                        });
                    };
                    if cursor as usize != entries.len() || entries.len() == previous {
                        return Err(describe(FileError::Invalid));
                    }
                    self.channel
                        .send(Msg::List {
                            id,
                            dir: dir.clone(),
                            cursor,
                        })
                        .map_err(describe)?;
                    last_activity = Instant::now();
                }
                Msg::Offered { id: n, clip } if n == id => {
                    let Download { names, dest, .. } = &action else {
                        return Err(describe(FileError::Invalid));
                    };
                    let offer = offer
                        .take()
                        .filter(|o| matches_download(o, clip, names))
                        .ok_or_else(|| describe(FileError::Invalid))?;
                    offer.ready();
                    let mut last = None::<Instant>;
                    let result = receive::download_blocking(
                        offer,
                        dest,
                        self.cancel,
                        |done, total| {
                            if last.is_none_or(|t| t.elapsed() >= Duration::from_millis(150))
                                || Some(done) == total
                            {
                                last = Some(Instant::now());
                                let _ = self.events.try_send(Event::Progress {
                                    id: self.id,
                                    done,
                                    total,
                                });
                            }
                        },
                        airhand_host::i18n::is_zh(),
                    )
                    .map_err(|e| format!("{e:#}"))?;
                    let Some((_, skipped)) = result else {
                        return Err(describe(FileError::Expired));
                    };
                    let _ = self.channel.send(Msg::Finish { id });
                    return Ok(Event::Finished {
                        id: self.id,
                        skipped: skipped as u32,
                    });
                }
                Msg::Progress { id: n, .. } if n == id && upload.is_some() => {
                    last_activity = Instant::now();
                }
                Msg::Done {
                    id: n,
                    error,
                    skipped,
                } if n == id => {
                    if let Some(e) = error {
                        let state = upload.as_ref().map(|grant| grant.progress().state);
                        return Err(describe(upload_error(e, state)));
                    }
                    if matches!(action, List { .. } | Download { .. }) {
                        return Err(describe(FileError::Invalid));
                    }
                    return Ok(Event::Finished {
                        id: self.id,
                        skipped: skipped
                            .saturating_add(upload.as_ref().map_or(0, |grant| grant.skipped())),
                    });
                }
                // Stale replies from a cancelled request never select a
                // destination or satisfy the next request.
                _ => {}
            }
        }
    }
}

fn valid_entry(entry: &FileEntry) -> bool {
    entry.path.len() == 1
        && valid_name(entry.name())
        && matches!(entry.kind, FileKind::Dir | FileKind::File)
}

fn matches_download(offer: &RemoteOffer, clip: u32, names: &[String]) -> bool {
    let mut expected: HashSet<_> = names.iter().map(String::as_str).collect();
    offer.clip() == clip
        && offer.is_current()
        && offer.items().len() == names.len()
        && offer
            .items()
            .iter()
            .all(|e| valid_entry(e) && expected.remove(e.name()))
}

pub fn home() -> PathBuf {
    std::env::home_dir().unwrap_or_default()
}

pub fn local_list(dir: &Path) -> Result<Vec<FileEntry>, String> {
    let mut entries = Vec::new();
    for item in fs::read_dir(dir).map_err(|e| e.to_string())? {
        let item = item.map_err(|e| e.to_string())?;
        let Ok(name) = item.file_name().into_string() else {
            continue;
        };
        let Ok(meta) = item.metadata() else { continue };
        if !airhand_link::files::LocalFs::visible(&name, &meta) {
            continue;
        }
        entries.push(FileEntry {
            path: vec![name],
            kind: if meta.is_dir() {
                FileKind::Dir
            } else {
                FileKind::File
            },
            size: if meta.is_dir() { 0 } else { meta.len() },
            mtime: meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_millis() as u64),
            target: None,
        });
        if entries.len() > MAX_TREE {
            return Err(describe(FileError::TooMany));
        }
    }
    entries.sort_by_cached_key(|e| (e.kind != FileKind::Dir, e.name().to_lowercase()));
    Ok(entries)
}

fn local_child(dir: &Path, name: &str) -> Result<PathBuf, String> {
    if !valid_name(name) || name.starts_with('.') || local_name(name) != name {
        return Err(describe(FileError::Invalid));
    }
    Ok(dir.join(name))
}

pub fn local_create(dir: &Path, name: &str) -> Result<(), String> {
    fs::create_dir(local_child(dir, name)?).map_err(|e| e.to_string())
}

pub fn local_rename(dir: &Path, name: &str, new_name: &str) -> Result<(), String> {
    let src = local_child(dir, name)?;
    let dest = local_child(dir, new_name)?;
    receive::rename_exclusive(&src, &dest).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remote_io_failure_keeps_the_upload_limit_reason() {
        let failed = Some(SendState::Failed(FileError::TooLarge));
        assert_eq!(upload_error(FileError::Io, failed), FileError::TooLarge);
        assert_eq!(upload_error(FileError::Denied, failed), FileError::Denied);
        assert_eq!(upload_error(FileError::Io, None), FileError::Io);
    }

    #[test]
    fn listing_and_edits_stay_inside_the_selected_folder() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("资料");
        fs::create_dir(&dir).unwrap();
        fs::write(dir.join("existing"), b"old").unwrap();
        fs::write(dir.join("a.txt"), b"new").unwrap();
        fs::write(dir.join(".hidden"), b"hidden").unwrap();
        local_create(&dir, "下载").unwrap();
        for name in ["", ".", "..", "../other", "C:foo", r"a\b", "NUL", "a:ads"] {
            assert!(local_create(&dir, name).is_err(), "{name}");
            assert!(local_rename(&dir, "a.txt", name).is_err(), "{name}");
        }
        assert!(local_rename(&dir, "a.txt", "existing").is_err());
        assert_eq!(fs::read(dir.join("existing")).unwrap(), b"old");
        local_rename(&dir, "a.txt", "b.txt").unwrap();
        let items = local_list(&dir).unwrap();
        assert_eq!(items.len(), 3);
        assert!(items.iter().all(valid_entry));
        assert_eq!(items[0].name(), "下载");
        assert_eq!(items[1].name(), "b.txt");
        assert_eq!(items[1].size, 3);
    }

    #[test]
    fn queue_cancellation_wakes_only_the_requested_job_and_drop_wakes_the_rest() {
        let (submit, queued) = mpsc::sync_channel(2);
        let client = Client {
            submit,
            pending: Default::default(),
        };
        let list = || Action::List { dir: vec![] };
        assert!(client.submit(1, list()));
        assert!(!client.submit(1, list()));
        assert!(client.submit(2, list()));
        assert!(!client.submit(3, list()));
        let (_, _, mut first) = queued.recv().unwrap();
        let (_, _, mut second) = queued.recv().unwrap();
        client.cancel(2);
        assert!(matches!(
            first.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert!(matches!(
            second.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        ));
        drop(client);
        assert!(matches!(
            first.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        ));
    }
}
