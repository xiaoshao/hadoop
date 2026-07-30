use fsimage_merge::storage::{latest_fsimage, list_edit_segments, normalize_storage_root};
use std::fs;
use tempfile::tempdir;

#[test]
fn normalize_accepts_storage_root() {
    let d = tempdir().unwrap();
    let root = d.path().join("nn");
    fs::create_dir_all(root.join("current")).unwrap();
    let got = normalize_storage_root(&root).unwrap();
    assert_eq!(got, root.canonicalize().unwrap());
}

#[test]
fn normalize_accepts_current_dir() {
    let d = tempdir().unwrap();
    let root = d.path().join("nn");
    fs::create_dir_all(root.join("current")).unwrap();
    let got = normalize_storage_root(&root.join("current")).unwrap();
    assert_eq!(got, root.canonicalize().unwrap());
}

#[test]
fn latest_fsimage_picks_highest_txid() {
    let d = tempdir().unwrap();
    let cur = d.path().join("current");
    fs::create_dir_all(&cur).unwrap();
    fs::write(cur.join("fsimage_0000000000000000120"), b"x").unwrap();
    fs::write(cur.join("fsimage_0000000000000000540"), b"y").unwrap();
    fs::write(cur.join("fsimage_0000000000000000540.md5"), b"z").unwrap();
    let latest = latest_fsimage(&cur).unwrap();
    assert!(latest.ends_with("fsimage_0000000000000000540"));
}

#[test]
fn list_edits_orders_by_start_txid() {
    let d = tempdir().unwrap();
    let cur = d.path().join("current");
    fs::create_dir_all(&cur).unwrap();
    fs::write(cur.join("edits_0000000000000000003-0000000000000000004"), b"").unwrap();
    fs::write(cur.join("edits_0000000000000000001-0000000000000000002"), b"").unwrap();
    fs::write(cur.join("edits_inprogress_0000000000000000005"), b"").unwrap();
    let segs = list_edit_segments(&cur).unwrap();
    assert_eq!(segs[0].start_txid, 1);
    assert_eq!(segs[1].start_txid, 3);
    assert!(segs[2].in_progress);
    assert_eq!(segs[2].start_txid, 5);
}
