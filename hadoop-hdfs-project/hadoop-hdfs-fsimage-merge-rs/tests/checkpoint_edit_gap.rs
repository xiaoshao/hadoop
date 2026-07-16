//! End-to-end coverage for the txid-gap guard in `checkpoint::merge_workdir`:
//! a NameNode storage directory whose edit log segments don't form an
//! unbroken chain right after the loaded fsimage's txid must fail the
//! merge, per the design doc's "Missing edit segment / txid gap -> Fail"
//! requirement.

use fsimage_merge::checkpoint::merge_workdir;
use fsimage_merge::error::MergeError;
use fsimage_merge::fsimage;
use fsimage_merge::namespace::Namespace;
use std::fs;
use tempfile::tempdir;

/// Writes a base `fsimage_<txid>` (+ `.md5`) for an empty namespace at
/// `txid` into `current`, so `merge_workdir` has something loadable.
fn write_base_image(current: &std::path::Path, txid: u64) {
    let mut ns = Namespace::empty();
    ns.txid = txid;
    let path = current.join(format!("fsimage_{txid:019}"));
    fsimage::save(&path, &ns).unwrap();
}

fn write_stub_segment(current: &std::path::Path, start: u64, end: u64) {
    // Content doesn't matter: the gap check runs before any segment bytes
    // are parsed, so an empty placeholder file is enough to exercise it.
    fs::write(
        current.join(format!("edits_{start:019}-{end:019}")),
        b"",
    )
    .unwrap();
}

#[test]
fn merge_workdir_fails_on_gap_after_base_image() {
    let d = tempdir().unwrap();
    let current = d.path().join("current");
    fs::create_dir_all(&current).unwrap();

    write_base_image(&current, 100);
    // Gap: first surviving segment should start at 101, not 105.
    write_stub_segment(&current, 105, 110);

    let err = merge_workdir(d.path()).unwrap_err();
    match err {
        MergeError::EditGap { expected, found } => {
            assert_eq!(expected, 101);
            assert_eq!(found, 105);
        }
        other => panic!("expected EditGap, got {other:?}"),
    }

    // No partial/incorrect checkpoint should have been written.
    assert!(!current.join("fsimage_0000000000000000110").exists());
    assert!(!current.join("seen_txid").exists());
}

#[test]
fn merge_workdir_fails_on_gap_between_segments() {
    let d = tempdir().unwrap();
    let current = d.path().join("current");
    fs::create_dir_all(&current).unwrap();

    write_base_image(&current, 100);
    write_stub_segment(&current, 101, 105);
    // Gap: next segment should start at 106, not 108.
    write_stub_segment(&current, 108, 110);

    let err = merge_workdir(d.path()).unwrap_err();
    match err {
        MergeError::EditGap { expected, found } => {
            assert_eq!(expected, 106);
            assert_eq!(found, 108);
        }
        other => panic!("expected EditGap, got {other:?}"),
    }
}
