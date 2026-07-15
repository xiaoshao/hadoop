use std::path::PathBuf;

use fsimage_merge::error::MergeError;
use fsimage_merge::fsimage;
use fsimage_merge::namespace::NodeKind;

#[test]
fn load_pseudo_fsimage_540() {
    let p = PathBuf::from(
        "/Users/zwshao/hadoop/run/pseudo-hdfs/namenode/current/fsimage_0000000000000000540",
    );
    if !p.exists() {
        eprintln!("skip: pseudo fsimage missing");
        return;
    }
    let ns = fsimage::load(&p).unwrap();
    assert_eq!(ns.txid, 540);
    assert!(ns
        .paths()
        .iter()
        .any(|(path, _)| path == "/user" || path == "/tmp" || path.starts_with('/')));
}

#[test]
fn load_pseudo_fsimage_120_has_expected_paths() {
    let p = PathBuf::from(
        "/Users/zwshao/hadoop/run/pseudo-hdfs/namenode/current/fsimage_0000000000000000120",
    );
    if !p.exists() {
        eprintln!("skip: pseudo fsimage missing");
        return;
    }
    let ns = fsimage::load(&p).unwrap();
    let paths = ns.paths();
    assert!(paths.iter().any(|(path, kind)| {
        (path == "/tmp" || path == "/user") && *kind == NodeKind::Directory
    }));
}

#[test]
fn rejects_bad_magic() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("not-an-fsimage");
    std::fs::write(&path, b"NOTAMAGIC-and-then-some-more-padding-bytes").unwrap();
    let err = fsimage::load(&path).unwrap_err();
    match err {
        MergeError::Other(_) => {}
        other => panic!("expected magic mismatch error, got {other:?}"),
    }
}
