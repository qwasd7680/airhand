//! The provider retains ownership of path and signed-in user checks.
use super::{Inner, RemoteOffer, serve};
use airhand_proto::files::{CHUNK, FileError, FileKind, FileMsg};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::io::Read;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use tokio::sync::oneshot;

type Answer = Result<[u8; 32], FileError>;
#[derive(Default)]
pub(super) struct Hashes {
    pending: Mutex<HashMap<u64, oneshot::Sender<Answer>>>,
    running: Mutex<HashMap<u64, Arc<AtomicBool>>>,
}

impl Hashes {
    pub(super) fn close(&self) {
        self.pending.lock().unwrap().clear();
        for flag in self.running.lock().unwrap().values() {
            flag.store(true, Ordering::Release);
        }
    }
}
struct Request<'a>(&'a Arc<Inner>, &'a Hashes, u64);
impl Drop for Request<'_> {
    fn drop(&mut self) {
        if self.1.pending.lock().unwrap().remove(&self.2).is_some() {
            self.0.send(FileMsg::StopHash(self.2));
        }
    }
}
impl RemoteOffer {
    pub async fn sha256(&self, path: &[String], size: u64, mtime: Option<u64>) -> Answer {
        if !self.verified() || !self.is_current() || !airhand_proto::files::valid_path(path) {
            return Err(FileError::Expired);
        }
        let inner = &self.inner;
        let hashes = &inner.manager.get().ok_or(FileError::Invalid)?.hashes;
        let (tx, rx) = oneshot::channel();
        let req = rand::random::<u64>();
        {
            let mut pending = hashes.pending.lock().unwrap();
            if pending.len() >= 2 || pending.contains_key(&req) {
                return Err(FileError::Busy);
            }
            if inner.is_closed() {
                return Err(FileError::Closed);
            }
            pending.insert(req, tx);
        }
        let _guard = Request(inner, hashes, req);
        inner.send(FileMsg::Hash {
            req,
            clip: self.clip(),
            path: path.to_vec(),
            size,
            mtime,
        });
        let result = tokio::time::timeout(Duration::from_secs(1800), rx)
            .await
            .map_err(|_| FileError::Closed)?
            .map_err(|_| FileError::Closed)?;
        if !self.is_current() {
            return Err(FileError::Expired);
        }
        result
    }
}
pub(super) fn received(inner: &Inner, req: u64, value: Option<[u8; 32]>, error: Option<FileError>) {
    if let Some(inbox) = inner.manager.get()
        && let Some(tx) = inbox.hashes.pending.lock().unwrap().remove(&req)
    {
        let _ = tx.send(match (value, error) {
            (Some(hash), None) => Ok(hash),
            (None, Some(e)) => Err(e),
            _ => Err(FileError::Invalid),
        });
    }
}
pub(super) fn stop(inner: &Inner, req: u64) {
    if let Some(inbox) = inner.manager.get()
        && let Some(flag) = inbox.hashes.running.lock().unwrap().get(&req)
    {
        flag.store(true, Ordering::Release);
    }
}
pub(super) fn answer(
    inner: &Arc<Inner>,
    req: u64,
    clip: u32,
    path: Vec<String>,
    size: u64,
    mtime: Option<u64>,
) {
    if !inner.verified.load(Ordering::Acquire) {
        return;
    }
    let Some(inbox) = inner.manager.get() else {
        return;
    };
    let stop = Arc::new(AtomicBool::new(false));
    {
        let mut running = inbox.hashes.running.lock().unwrap();
        if running.len() >= 2 || running.contains_key(&req) {
            inner.send(FileMsg::Digest {
                req,
                value: None,
                error: Some(FileError::Busy),
            });
            return;
        }
        running.insert(req, stop.clone());
    }
    let owner = inner.clone();
    inner.rt.spawn(async move {
        let result = hash(&owner, clip, path, size, mtime, stop.clone()).await;
        if let Some(inbox) = owner.manager.get() {
            inbox.hashes.running.lock().unwrap().remove(&req);
        }
        if !stop.load(Ordering::Acquire) && !owner.is_closed() {
            owner.send(FileMsg::Digest {
                req,
                value: result.ok(),
                error: result.err(),
            });
        }
    });
}
async fn hash(
    inner: &Arc<Inner>,
    clip: u32,
    path: Vec<String>,
    size: u64,
    mtime: Option<u64>,
    stop: Arc<AtomicBool>,
) -> Answer {
    let offer = serve::find(inner, clip, &path, FileKind::File)?;
    if !inner.direct_files()
        && let Some(limit) = inner.batch_limit()
        && (size > limit || !offer.within(limit).await?)
    {
        return Err(FileError::TooLarge);
    }
    tokio::task::spawn_blocking(move || {
        let serve::Source::Local(provider) = &offer.source else {
            return Err(FileError::Denied);
        };
        let open = || {
            if stop.load(Ordering::Acquire) || *offer.revoked.borrow() {
                return Err(FileError::Expired);
            }
            let (reader, meta) = provider.open(&path, 0)?;
            if meta.kind != FileKind::File || meta.size != size || meta.mtime != mtime {
                return Err(FileError::Changed);
            }
            Ok(reader)
        };
        let mut reader = open()?;
        let mut digest = Sha256::new();
        let mut buf = vec![0; CHUNK];
        let mut left = size;
        while left > 0 {
            if stop.load(Ordering::Acquire) || *offer.revoked.borrow() {
                return Err(FileError::Expired);
            }
            let len = left.min(CHUNK as u64) as usize;
            let n = reader.read(&mut buf[..len]).map_err(|_| FileError::Io)?;
            if n == 0 {
                return Err(FileError::Changed);
            }
            digest.update(&buf[..n]);
            left -= n as u64;
        }
        drop(reader);
        // Refuse a file that changed during hashing.
        drop(open()?);
        Ok(digest.finalize().into())
    })
    .await
    .map_err(|_| FileError::Io)?
}
