use super::*;
use airhand_proto::files::FileKind;
use std::io::Write;
use tempfile::tempdir;

fn key(dest: &Path, id: u8) -> Key {
    Key {
        id: [id; 32],
        dest: dest.canonicalize().unwrap(),
        upload: true,
    }
}

fn item(name: &str, size: u64) -> FileEntry {
    FileEntry {
        path: vec![name.to_owned()],
        kind: FileKind::File,
        size,
        mtime: Some(123),
        target: None,
    }
}

#[tokio::test]
async fn a_reconnect_reopens_the_same_partial_and_only_publishes_verified_bytes() {
    let out = tempdir().unwrap();
    let dest = out.path();
    let key = key(dest, 1);
    let items = [item("first", 2), item("文档", 6)];
    let second = &items[1];
    let digest = Sha256::digest(b"abcdef").into();
    let retry = || Attempt::begin(key.clone(), &items, &|_| {});
    let attempt = retry().unwrap();
    assert_eq!(file_error(&retry().err().unwrap()), FileError::Busy);
    attempt.published(Receipt {
        processed: 1,
        saved: 1,
        bytes: 2,
        ..Default::default()
    });
    let target = dest.join("reserved");
    fs::write(&target, b"").unwrap();
    let mut f = attempt.open(&second.path, second, &target).unwrap();
    assert_eq!(
        attempt
            .offset(&second.path, second, digest, &mut f)
            .unwrap(),
        0
    );
    f.write_all(b"abc").unwrap();
    drop(f);
    attempt.finish(true);

    let attempt = retry().unwrap();
    assert_eq!(attempt.receipt().processed, 1);
    assert_eq!(attempt.receipt().bytes, 2);
    let mut f = attempt.open(&second.path, second, &target).unwrap();
    assert_eq!(
        attempt
            .offset(&second.path, second, digest, &mut f)
            .unwrap(),
        3
    );
    f.write_all(b"def").unwrap();
    attempt
        .verify(&second.path, second, &mut f, &mut [0; 2], false)
        .await
        .unwrap();
    drop(f);
    attempt.assemble().unwrap();
    attempt.published(Receipt {
        processed: 2,
        saved: 2,
        bytes: 8,
        ..Default::default()
    });
    attempt.finish(true);
    let repeated = retry().unwrap();
    assert_eq!((repeated.receipt().saved, repeated.receipt().bytes), (2, 8));
    repeated.finish(false);
    assert_eq!(fs::read(&target).unwrap(), b"abcdef");
    assert_eq!(dest.read_dir().unwrap().count(), 1);
}

#[tokio::test]
async fn corruption_and_source_substitution_are_not_published() {
    let out = tempdir().unwrap();
    let dest = out.path();
    let key = key(dest, 2);
    let items = [item("test", 3)];
    let entry = &items[0];
    let retry = || Attempt::begin(key.clone(), &items, &|_| {});
    let attempt = retry().unwrap();
    let path = dest.join("target");
    let mut f = attempt.open(&entry.path, entry, &path).unwrap();
    let hash = Sha256::digest(b"abc").into();
    attempt.offset(&entry.path, entry, hash, &mut f).unwrap();
    let mismatch = attempt
        .offset(&entry.path, entry, [9; 32], &mut f)
        .unwrap_err();
    assert_eq!(file_error(&mismatch), FileError::Changed);
    f.write_all(b"abx").unwrap();
    let error = attempt
        .verify(&entry.path, entry, &mut f, &mut [0; 4], true)
        .await
        .unwrap_err()
        .context("test");
    assert_eq!(file_error(&error), FileError::Integrity);
    drop(f);
    assert!(attempt.assemble().is_err());
    attempt.finish(false);
    assert_eq!(dest.read_dir().unwrap().count(), 0);
}

#[test]
fn permanent_failure_discards_bad_bytes_but_keeps_committed_roots() {
    let out = tempdir().unwrap();
    let dest = out.path();
    let key = key(dest, 9);
    let items = [item("saved", 4), item("failed", 3)];
    let original = || Attempt::begin(key.clone(), &items, &|_| {}).unwrap();
    let attempt = original();
    fs::write(dest.join("saved"), b"keep").unwrap();
    attempt.published(Receipt {
        processed: 1,
        saved: 1,
        bytes: 4,
        ..Default::default()
    });
    let second = &items[1];
    let mut file = attempt
        .open(&second.path, second, &dest.join("empty"))
        .unwrap();
    file.write_all(b"bad").unwrap();
    drop(file);
    attempt.finish(false);
    assert_eq!(dest.read_dir().unwrap().count(), 1);
    for _ in 0..2 {
        let changed = [item("saved", 7), item("failed", 3)];
        let err = Attempt::begin(key.clone(), &changed, &|_| {})
            .err()
            .unwrap();
        assert_eq!(file_error(&err), FileError::Changed);
    }
    let retry = original();
    assert_eq!(retry.receipt().processed, 1);
    assert_eq!(retry.receipt().bytes, 4);
    assert!(retry.state.borrow().parts.is_empty());
    retry.finish(false);
    assert_eq!(fs::read(dest.join("saved")).unwrap(), b"keep");
}

#[test]
fn expired_partials_are_cleaned_only_in_the_active_destination() {
    let out = tempdir().unwrap();
    let dest = out.path();
    let items = [item("zero", 0)];
    let entry = &items[0];
    let first = key(dest, 3);
    let attempt = Attempt::begin(first, &items, &|_| {}).unwrap();
    drop(
        attempt
            .open(&entry.path, entry, &dest.join("unused"))
            .unwrap(),
    );
    let dir = attempt.state.borrow().dir.clone().unwrap();
    fs::write(dir.join("user-file"), b"keep").unwrap();
    attempt.finish(true);
    CACHE
        .lock()
        .unwrap()
        .get_mut(&key(dest, 3))
        .unwrap()
        .as_mut()
        .unwrap()
        .touched -= TTL;

    let other = tempdir().unwrap();
    Attempt::begin(key(other.path(), 3), &items, &|_| {})
        .unwrap()
        .finish(false);
    assert_eq!(dir.read_dir().unwrap().count(), 2);
    Attempt::begin(key(dest, 4), &items, &|_| {})
        .unwrap()
        .finish(false);
    assert_eq!(dir.read_dir().unwrap().count(), 1);
    assert_eq!(fs::read(dir.join("user-file")).unwrap(), b"keep");
}

#[test]
fn a_replaced_partial_is_never_appended_or_deleted() {
    let out = tempdir().unwrap();
    let dest = out.path();
    let items = [item("file", 8)];
    let entry = &items[0];
    let retry = || Attempt::begin(key(dest, 5), &items, &|_| {}).unwrap();
    let attempt = retry();
    let target = dest.join("reserved");
    drop(attempt.open(&entry.path, entry, &target).unwrap());
    let part = attempt.state.borrow().parts[&fingerprint(&entry.path, entry)]
        .path
        .clone();
    attempt.finish(true);

    let victim = dest.join("private");
    fs::write(&victim, b"private").unwrap();
    fs::remove_file(&part).unwrap();
    fs::hard_link(&victim, &part).unwrap();
    let attempt = retry();
    assert!(attempt.open(&entry.path, entry, &target).is_err());
    attempt.finish(false);
    assert_eq!(fs::read(&part).unwrap(), b"private");
    assert_eq!(fs::read(&victim).unwrap(), b"private");
}

#[test]
fn explicit_cancellation_only_discards_an_idle_matching_partial() {
    let out = tempdir().unwrap();
    let dest = out.path();
    let items = [item("file", 3)];
    let entry = &items[0];
    let attempt = Attempt::begin(key(dest, 6), &items, &|_| {}).unwrap();
    drop(
        attempt
            .open(&entry.path, entry, &dest.join("reserved"))
            .unwrap(),
    );
    discard_partial(dest, [6; 32], true);
    attempt.finish(true);
    discard_partial(dest, [6; 32], false);
    discard_partial(dest, [7; 32], true);
    assert_eq!(dest.read_dir().unwrap().count(), 1);
    discard_partial(dest, [6; 32], true);
    assert_eq!(dest.read_dir().unwrap().count(), 0);
}

#[test]
fn startup_reclaims_only_registered_orphans_after_the_worker_exits() {
    let out = tempdir().unwrap();
    let dest = out.path();
    let items = [item("large", 3)];
    let entry = &items[0];
    let attempt = Attempt::begin(key(dest, 8), &items, &|_| {}).unwrap();
    drop(
        attempt
            .open(&entry.path, entry, &dest.join("unused"))
            .unwrap(),
    );
    let partial = attempt.state.borrow().dir.clone().unwrap();
    let unrelated = dest.join(format!(".airhand-receive-{}", "a".repeat(32)));
    fs::create_dir(&unrelated).unwrap();
    fs::write(unrelated.join("owned"), b"keep").unwrap();
    attempt.finish(true);
    recover();
    assert!(partial.exists());
    // Simulate a restart losing the handle to the (now unlocked) journal.
    CACHE.lock().unwrap().remove(&key(dest, 8));
    recover();
    assert!(!partial.exists());
    assert_eq!(fs::read(unrelated.join("owned")).unwrap(), b"keep");
}
