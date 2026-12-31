//! File-only sessions have their own single, ordered consumer. They never
//! publish offers to an OS clipboard. Manager messages on any other session
//! are inert, including on a desktop with clipboard sync enabled.
use std::path::PathBuf;
use std::sync::Mutex;

use airhand_proto::files::{FileError, FileMsg, ManagerMsg};
use tokio::sync::mpsc;

use super::{FileSend, Files, LocalFs, RemoteOffer, Selection, serve};

impl LocalFs {
    /// File manager listings and recursive uploads must show the same items.
    /// Filter before announcing names, calculating totals or checking quotas.
    pub fn visible(name: &str, meta: &std::fs::Metadata) -> bool {
        if name.starts_with('.')
            || !airhand_proto::files::valid_name(name)
            || !(meta.is_dir() || meta.is_file())
        {
            return false;
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt;
            // HIDDEN | SYSTEM | REPARSE_POINT
            if meta.file_attributes() & (0x2 | 0x4 | 0x400) != 0 {
                return false;
            }
        }
        #[cfg(target_os = "macos")]
        {
            use std::os::macos::fs::MetadataExt;
            if meta.st_flags() & libc::UF_HIDDEN != 0 {
                return false;
            }
        }
        true
    }
}

#[derive(Debug)]
pub enum ManagerEvent {
    Message(ManagerMsg),
    Offer(RemoteOffer),
}

pub(super) struct Inbox {
    tx: Mutex<Option<mpsc::Sender<ManagerEvent>>>,
    rx: Mutex<Option<mpsc::Receiver<ManagerEvent>>>,
}

impl Inbox {
    pub(super) fn close(&self) {
        self.tx.lock().unwrap().take();
        self.rx.lock().unwrap().take();
    }
}

pub struct FileChannel {
    files: Files,
    rx: mpsc::Receiver<ManagerEvent>,
}

impl Files {
    /// Called by the two session constructors after a Files handshake and
    /// before starting the lane readers. There is no in-session upgrade.
    pub(crate) fn enable_manager(&self) {
        self.0.manager.get_or_init(|| {
            let (tx, rx) = mpsc::channel(8);
            Inbox {
                tx: Mutex::new(Some(tx)),
                rx: Mutex::new(Some(rx)),
            }
        });
    }

    pub fn manager(&self) -> Option<FileChannel> {
        let rx = self.0.manager.get()?.rx.lock().unwrap().take()?;
        Some(FileChannel {
            files: self.clone(),
            rx,
        })
    }

    pub(super) fn deliver(&self, event: ManagerEvent) {
        if let Some(inbox) = self.0.manager.get() {
            let tx = inbox.tx.lock().unwrap().clone();
            if tx.is_none_or(|tx| tx.try_send(event).is_err()) {
                // Losing a request or its matching offer breaks ordering.
                self.close();
            }
        }
    }

    pub fn send_manager(&self, msg: ManagerMsg) -> Result<(), FileError> {
        if self.0.manager.get().is_none() || self.0.is_closed() {
            return Err(FileError::Closed);
        }
        self.0
            .peer
            .send(FileMsg::Manager(msg))
            .then_some(())
            .ok_or(FileError::Busy)
    }

    /// Acknowledging or cancelling a download also revokes later reads.
    pub fn revoke_offer(&self, clip: u32) {
        if self.0.manager.get().is_some() {
            serve::revoke_clip(&self.0, clip);
        }
    }
}

impl FileChannel {
    pub fn send(&self, msg: ManagerMsg) -> Result<(), FileError> {
        self.files.send_manager(msg)
    }

    pub async fn recv(&mut self) -> Option<ManagerEvent> {
        let event = self.rx.recv().await?;
        (!self.files.0.is_closed()).then_some(event)
    }

    pub fn runtime(&self) -> &tokio::runtime::Handle {
        &self.files.0.rt
    }

    /// Run on a blocking worker. Dropping the handle aborts the upload.
    pub fn offer(
        &self,
        paths: &[PathBuf],
        active: impl Fn() -> bool,
    ) -> Result<FileSend, FileError> {
        let selection = Selection::snapshot(paths, || active() && !self.files.0.is_closed(), true)?;
        if !active() {
            return Err(FileError::Expired);
        }
        selection.publish(&self.files)
    }
}
