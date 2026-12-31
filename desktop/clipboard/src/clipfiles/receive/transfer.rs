//! After the user accepts, materialize one top-level item at a time. Listings are
//! relative to the offered folder.
//! Only directories we created inside the private stage can become a child's parent.

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
#[cfg(target_os = "macos")]
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use airhand_link::files::RemoteOffer;
use airhand_proto::files::{CHUNK, FileEntry, FileError, FileKind, MAX_TREE, valid_path};
use anyhow::{Context, Result, ensure};

use super::staging::{Stage, private_dir};
use super::{Progress, available_name};

macro_rules! tr {
    ($zh:expr, $cn:literal, $en:literal $(,)?) => {
        if $zh { format!($cn) } else { format!($en) }
    };
}

fn remote_error(e: FileError, is_zh: bool) -> anyhow::Error {
    anyhow::Error::msg(match e {
        FileError::TooLarge => tr!(
            is_zh,
            "超出中转服务器的文件大小上限。",
            "The files exceed the relay's size limit."
        ),
        FileError::Changed | FileError::NotFound => tr!(
            is_zh,
            "源文件已改变或被移除，请重新复制。",
            "The source file changed or was removed. Copy it again."
        ),
        FileError::Closed | FileError::Expired => tr!(
            is_zh,
            "文件清单已失效，请在连接中重新复制。",
            "The offer expired. Copy the files again while connected."
        ),
        FileError::Denied => tr!(
            is_zh,
            "对方没有权限读取源文件。",
            "The other device cannot read the source file."
        ),
        _ => tr!(
            is_zh,
            "读取远程文件失败（{e:?}）。",
            "Could not read the remote files ({e:?})."
        ),
    })
}

fn new_file(path: &Path) -> std::io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(target_os = "macos")]
    options.mode(0o600).custom_flags(libc::O_NOFOLLOW_ANY);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT;
        options
            .share_mode(0)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT.0);
    }
    options.open(path)
}

pub(super) async fn download(
    offer: &RemoteOffer,
    stage: &Stage,
    progress: &Mutex<Progress>,
    is_zh: bool,
) -> Result<(usize, usize)> {
    let check = || {
        if offer.is_current() {
            Ok(())
        } else {
            Err(remote_error(FileError::Expired, is_zh))
        }
    };
    check()?;
    let mut buf = vec![0; CHUNK];
    save(
        offer.items(),
        stage,
        async |path| {
            check()?;
            let tree = offer
                .list(path, true)
                .await
                .map_err(|e| remote_error(e, is_zh))?;
            check()?;
            Ok(tree)
        },
        async |path, entry, mut file| {
            check()?;
            let mut source = offer.open(path, entry.size, entry.mtime);
            while source.position() < entry.size {
                let n = source
                    .read(&mut buf)
                    .await
                    .map_err(|e| remote_error(e, is_zh))?;
                ensure!(n != 0, "incomplete file");
                file.write_all(&buf[..n])?;
                progress.lock().unwrap().done += n as u64;
                tokio::task::yield_now().await;
            }
            file.flush()?;
            check()
        },
        |total| progress.lock().unwrap().total = Some(total),
    )
    .await
}

fn add_sizes(entries: &[FileEntry], total: u64) -> Result<u64> {
    entries
        .iter()
        .filter(|entry| entry.kind == FileKind::File)
        .try_fold(total, |sum, entry| {
            sum.checked_add(entry.size)
                .context("transfer size overflow")
        })
}

pub(in crate::clipfiles) async fn save(
    items: &[FileEntry],
    stage: &Stage,
    list: impl AsyncFn(&[String]) -> Result<Vec<FileEntry>>,
    mut fill: impl AsyncFnMut(Vec<String>, &FileEntry, File) -> Result<()>,
    set_total: impl Fn(u64),
) -> Result<(usize, usize)> {
    let mut saved = 0;
    let mut skipped = 0;
    // Keep at most one listing in memory; a batch can contain thousands of large trees.
    let mut total = add_sizes(items, 0)?;
    let mut unlisted = items.iter().filter(|i| i.kind == FileKind::Dir).count();
    if unlisted == 0 {
        set_total(total);
    }
    for root in items {
        tokio::task::yield_now().await;
        ensure!(
            root.path.len() == 1 && valid_path(&root.path),
            "invalid offered filename"
        );
        match root.kind {
            FileKind::File => fill(root.path.clone(), root, new_file(&stage.item)?)
                .await
                .with_context(|| root.name().to_owned())?,
            FileKind::Dir => {
                private_dir(&stage.item)?;
                #[cfg(windows)]
                let mut pins = vec![super::staging::pin_dir(&stage.item)?];
                let entries = list(&root.path).await?;
                ensure!(entries.len() <= MAX_TREE, "directory listing too large");
                total = add_sizes(&entries, total)?;
                unlisted -= 1;
                if unlisted == 0 {
                    set_total(total);
                }
                let mut dirs = HashMap::from([(Vec::new(), stage.item.clone())]);
                for entry in entries {
                    tokio::task::yield_now().await;
                    ensure!(valid_path(&entry.path), "invalid path in directory listing");
                    let (name, parents) = entry.path.split_last().expect("validated path");
                    let parent = dirs
                        .get(parents)
                        .context("missing directory in file listing")?;
                    match entry.kind {
                        FileKind::Dir => {
                            let path = available_name(parent, name, |p| {
                                private_dir(p).map(|_| PathBuf::from(p))
                            })?;
                            #[cfg(windows)]
                            pins.push(super::staging::pin_dir(&path)?);
                            ensure!(
                                dirs.insert(entry.path, path).is_none(),
                                "duplicate directory in file listing"
                            );
                        }
                        FileKind::File => {
                            let file = available_name(parent, name, new_file)?;
                            let mut remote = root.path.clone();
                            remote.extend_from_slice(&entry.path);
                            fill(remote, &entry, file)
                                .await
                                .with_context(|| entry.name().to_owned())?;
                        }
                        _ => skipped += 1,
                    }
                }
            }
            _ => {
                skipped += 1;
                continue;
            }
        }
        stage
            .publish(root.name())
            .with_context(|| root.name().to_owned())?;
        saved += 1;
    }
    Ok((saved, skipped))
}
