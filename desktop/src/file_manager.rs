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
pub use airhand_link::files::transfer_token;
use airhand_link::files::{FileChannel, ManagerEvent, RemoteOffer, SendState, TransferPolicy};
use airhand_proto::files::{
    FileEntry, FileError, FileKind, MAX_OFFER, MAX_TREE, ManagerMsg as Msg, PAGE, valid_name,
    valid_path,
};
use tokio::sync::oneshot;

use crate::ui::tr;

#[derive(Debug, Clone)]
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
        token: [u8; 16],
        dir: Vec<String>,
        paths: Vec<PathBuf>,
    },
    Download {
        token: [u8; 16],
        dir: Vec<String>,
        names: Vec<String>,
        dest: PathBuf,
    },
}

#[derive(Debug)]
pub enum Event {
    Policy {
        verified: bool,
        direct: bool,
        relay_limit: Option<u64>,
        segment: Option<u64>,
    },
    Checking {
        id: u64,
        active: bool,
    },
    Retrying {
        id: u64,
        attempt: u8,
    },
    Rate {
        id: u64,
        bytes_per_second: Option<u64>,
    },
    Interrupted {
        id: u64,
    },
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

// None is an explicit user cancellation. A dropped client removes the slot
// altogether so that a disconnect never erases the resume checkpoint.
type Pending = Arc<Mutex<HashMap<u64, Option<oneshot::Sender<()>>>>>;

impl From<TransferPolicy> for Event {
    fn from(p: TransferPolicy) -> Self {
        Self::Policy {
            verified: p.verified,
            direct: p.direct,
            relay_limit: p.relay_limit,
            segment: p.segment,
        }
    }
}

fn retry_delay(action: &Action, error: FileError, verified: bool, attempt: u8) -> Option<Duration> {
    // Only transfers with a stable receipt can be replayed after a lost reply.
    (verified
        && matches!(action, Action::Upload { .. } | Action::Download { .. })
        && matches!(error, FileError::Busy | FileError::Closed)
        && attempt < 3)
        .then(|| Duration::from_millis(500 << attempt))
}

pub struct Client {
    submit: mpsc::SyncSender<(u64, Action, oneshot::Receiver<()>)>,
    pending: Pending,
}

impl Client {
    pub fn start(mut channel: FileChannel) -> (Self, async_channel::Receiver<Event>) {
        let (submit, jobs) = mpsc::sync_channel::<(u64, Action, oneshot::Receiver<()>)>(128);
        let (events, rx) = async_channel::unbounded();
        let pending = Pending::default();
        let live = pending.clone();
        let result = std::thread::Builder::new()
            .name("file-manager".into())
            .spawn(move || {
                let mut sequence = 0u32;
                let mut previous = None;
                loop {
                    let policy = channel.policy();
                    if previous != Some(policy) {
                        let _ = events.try_send(policy.into());
                        previous = Some(policy);
                    }
                    let (id, action, mut cancel) = match jobs.recv_timeout(Duration::from_secs(1)) {
                        Ok(job) => job,
                        Err(mpsc::RecvTimeoutError::Timeout) if !channel.closed() => continue,
                        Err(_) => break,
                    };
                    if events.is_closed() {
                        break;
                    }
                    let active = || live.lock().unwrap().get(&id).is_some_and(Option::is_some);
                    if !active() {
                        live.lock().unwrap().remove(&id);
                        let _ = events.try_send(Event::Cancelled { id });
                        continue;
                    }
                    let mut attempt = 0;
                    let result = loop {
                        if !active() || channel.closed() {
                            break Err(FileError::Closed);
                        }
                        let Some(next) = sequence.checked_add(1) else {
                            return;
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
                        let result = job.run(&action, active);
                        let Err(error) = result else { break result };
                        if !active() || channel.closed() {
                            break result;
                        }
                        let Some(delay) =
                            retry_delay(&action, error, channel.policy().verified, attempt)
                        else {
                            break result;
                        };
                        // Keep the receiver's checkpoint on transport failures.
                        let _ = channel.send(Msg::Suspend { id: sequence });
                        attempt += 1;
                        let _ = events.try_send(Event::Retrying { id, attempt });
                        let (tx, rx) = oneshot::channel();
                        {
                            let mut pending = live.lock().unwrap();
                            let Some(Some(slot)) = pending.get_mut(&id) else {
                                break result;
                            };
                            *slot = tx;
                        }
                        cancel = rx;
                        let cancelled = channel.runtime().block_on(async {
                            tokio::select! {
                                _ = &mut cancel => true,
                                _ = tokio::time::sleep(delay) => false,
                            }
                        });
                        if cancelled {
                            break result;
                        }
                    };
                    // The first listing negotiates features. Deliver the result
                    // before the UI considers resubmitting suspended transfers.
                    let policy = channel.policy();
                    if previous != Some(policy) {
                        let _ = events.try_send(policy.into());
                        previous = Some(policy);
                    }
                    let cancelled = matches!(live.lock().unwrap().remove(&id), Some(None));
                    let event = match result {
                        Ok(event) => event,
                        Err(error) => {
                            let transfer =
                                matches!(action, Action::Upload { .. } | Action::Download { .. });
                            if transfer && !channel.closed() {
                                let msg = if !cancelled
                                    && channel.policy().verified
                                    && matches!(error, FileError::Closed | FileError::Busy)
                                {
                                    Msg::Suspend { id: sequence }
                                } else {
                                    Msg::Cancel { id: sequence }
                                };
                                let _ = channel.send(msg);
                            }
                            if cancelled {
                                if let Action::Download { dest, token, .. } = &action
                                    && let Some(key) = channel.resume_id(*token)
                                {
                                    receive::discard_partial(dest, key, false);
                                }
                                Event::Cancelled { id }
                            } else if transfer && channel.closed() {
                                Event::Interrupted { id }
                            } else {
                                Event::Failed {
                                    id,
                                    reason: describe(error),
                                }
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
        live.insert(id, Some(tx));
        true
    }

    pub fn cancel(&self, id: u64) {
        if let Some(tx) = self
            .pending
            .lock()
            .unwrap()
            .get_mut(&id)
            .and_then(Option::take)
        {
            let _ = tx.send(());
        }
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
        FileError::Integrity => tr(
            "SHA-256 校验失败，未保存该项目，请重新传输。",
            "SHA-256 mismatch. The item was not saved. Transfer it again.",
        ),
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
        FileError::Closed => tr(
            "文件连接中断或超时，请重试。",
            "The file connection closed or timed out. Retry the transfer.",
        ),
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
    fn run(mut self, action: &Action, active: impl Fn() -> bool) -> Result<Event, FileError> {
        use Action::*;
        let id = self.sequence;
        let policy = self.channel.policy();
        if !policy.direct
            && policy.relay_limit == Some(0)
            && matches!(action, Upload { .. } | Download { .. })
        {
            return Err(FileError::TooLarge);
        }
        let dir = match action {
            List { dir }
            | Create { dir, .. }
            | Rename { dir, .. }
            | Upload { dir, .. }
            | Download { dir, .. } => dir,
        };
        if !(dir.is_empty() && matches!(action, List { .. })) && !valid_path(dir) {
            return Err(FileError::Invalid);
        }
        let mut upload = None;
        let request = match action {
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
                    return Err(FileError::Invalid);
                }
                Msg::Download {
                    id,
                    dir: dir.clone(),
                    names: names.clone(),
                }
            }
            Upload { dir, paths, token } => {
                let grant = self.channel.offer(paths, &active)?;
                let clip = grant.clip();
                upload = Some(grant);
                Msg::Upload {
                    id,
                    dir: dir.clone(),
                    clip,
                    token: self.channel.policy().verified.then_some(*token),
                }
            }
        };
        if !active() {
            return Err(FileError::Expired);
        }
        self.channel.send(request)?;
        let mut offer = None;
        let mut entries = Vec::new();
        let mut seen = HashSet::new();
        let mut last_activity = Instant::now();
        let mut last_bytes = None;
        let mut checking = false;
        let mut last_rate = None;
        let mut last_policy = self.channel.policy();
        let mut receiving = false;
        let rt = self.channel.runtime().clone();
        loop {
            let timeout = Duration::from_secs(if checking { 1800 } else { 90 });
            if last_activity.elapsed() > timeout {
                return Err(FileError::Closed);
            }
            let policy = self.channel.policy();
            if last_policy != policy {
                let _ = self.events.try_send(policy.into());
                last_policy = policy;
            }
            if let Some(grant) = &upload {
                let rate = self.channel.rate(true);
                if last_rate != rate {
                    last_rate = rate;
                    let _ = self.events.try_send(Event::Rate {
                        id: self.id,
                        bytes_per_second: rate,
                    });
                }
                let p = grant.progress();
                if let SendState::Failed(e) = p.state {
                    return Err(e);
                }
                if !receiving && last_bytes != Some(p.bytes) {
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
                    _ = &mut self.cancel => Err(FileError::Expired),
                    event = self.channel.recv() => event.map(Some).ok_or(FileError::Closed),
                    _ = tokio::time::sleep(Duration::from_millis(200)), if upload.is_some() => Ok(None),
                    _ = tokio::time::sleep(timeout) => Err(FileError::Closed),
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
                    let List { dir } = action else {
                        return Err(FileError::Invalid);
                    };
                    if page.len() > PAGE || entries.len() + page.len() > MAX_TREE {
                        return Err(FileError::TooMany);
                    }
                    if page
                        .iter()
                        .any(|e| !valid_entry(e) || !seen.insert(e.name().to_owned()))
                    {
                        return Err(FileError::Invalid);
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
                        return Err(FileError::Invalid);
                    }
                    self.channel.send(Msg::List {
                        id,
                        dir: dir.clone(),
                        cursor,
                    })?;
                    last_activity = Instant::now();
                }
                Msg::Offered { id: n, clip } if n == id => {
                    let Download {
                        names, dest, token, ..
                    } = action
                    else {
                        return Err(FileError::Invalid);
                    };
                    let offer = offer
                        .take()
                        .filter(|o| matches_download(o, clip, names))
                        .ok_or(FileError::Invalid)?;
                    offer.ready();
                    let mut last = None::<Instant>;
                    let progress = |done, total| {
                        if last.is_none_or(|t| t.elapsed() >= Duration::from_millis(150))
                            || Some(done) == total
                        {
                            last = Some(Instant::now());
                            let rate = self.channel.rate(false);
                            if last_rate != rate {
                                last_rate = rate;
                                let _ = self.events.try_send(Event::Rate {
                                    id: self.id,
                                    bytes_per_second: rate,
                                });
                            }
                            let _ = self.events.try_send(Event::Progress {
                                id: self.id,
                                done,
                                total,
                            });
                        }
                    };
                    let zh = airhand_host::i18n::is_zh();
                    let result = if let Some(key) = self.channel.resume_id(*token) {
                        receive::save_resumable(
                            offer,
                            dest,
                            self.cancel,
                            progress,
                            Some(zh),
                            key,
                            |active| {
                                let _ = self.events.try_send(Event::Checking {
                                    id: self.id,
                                    active,
                                });
                            },
                        )
                    } else {
                        receive::download_blocking(offer, dest, self.cancel, progress, zh)
                    }
                    .map_err(|e| receive::file_error(&e))?;
                    let Some((_, skipped)) = result else {
                        return Err(FileError::Expired);
                    };
                    let _ = self.channel.send(Msg::Finish { id });
                    return Ok(Event::Finished {
                        id: self.id,
                        skipped: skipped as u32,
                    });
                }
                Msg::Checking { id: n, active } if n == id && upload.is_some() => {
                    checking = active;
                    last_activity = Instant::now();
                    let _ = self.events.try_send(Event::Checking {
                        id: self.id,
                        active,
                    });
                }
                Msg::Progress { id: n, done, total } if n == id && upload.is_some() => {
                    if self.channel.policy().verified {
                        receiving = true;
                        let _ = self.events.try_send(Event::Progress {
                            id: self.id,
                            done,
                            total,
                        });
                    }
                    last_activity = Instant::now();
                }
                Msg::Done {
                    id: n,
                    error,
                    skipped,
                } if n == id => {
                    if let Some(e) = error {
                        let state = upload.as_ref().map(|grant| grant.progress().state);
                        return Err(upload_error(e, state));
                    }
                    if matches!(action, List { .. } | Download { .. }) {
                        return Err(FileError::Invalid);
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
    fn only_confirmed_idempotent_transfers_retry_with_bounded_backoff() {
        let upload = Action::Upload {
            paths: vec![],
            dir: vec![],
            token: [1; 16],
        };
        let rename = Action::Rename {
            dir: vec![],
            name: "a".into(),
            new_name: "b".into(),
        };
        for error in [FileError::Busy, FileError::Closed] {
            assert!(retry_delay(&rename, error, true, 0).is_none());
            assert!(retry_delay(&upload, error, false, 0).is_none());
            for (n, ms) in [500, 1000, 2000].into_iter().enumerate() {
                assert_eq!(
                    retry_delay(&upload, error, true, n as u8),
                    Some(Duration::from_millis(ms))
                );
            }
            assert!(retry_delay(&upload, error, true, 3).is_none());
        }
        for e in [
            FileError::Integrity,
            FileError::TooLarge,
            FileError::Denied,
            FileError::Changed,
            FileError::Expired,
        ] {
            assert!(retry_delay(&upload, e, true, 0).is_none());
        }
    }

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
        assert_eq!(second.try_recv(), Ok(()));
        drop(client);
        assert!(matches!(
            first.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        ));
    }
}
