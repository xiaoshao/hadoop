use std::path::PathBuf;

use fsimage_merge::fsimage;
use fsimage_merge::namespace::NodeKind;

/// Optional: load a real fsimage pointed to by `FSIMAGE_MERGE_FSIMAGE`.
/// Pure Rust reader — no Java / `hdfs oiv`.
#[test]
fn load_fsimage_from_env_if_set() {
    let Some(raw) = std::env::var_os("FSIMAGE_MERGE_FSIMAGE") else {
        eprintln!("skip: set FSIMAGE_MERGE_FSIMAGE to exercise live fsimage load");
        return;
    };
    let p = PathBuf::from(raw);
    if !p.exists() {
        eprintln!("skip: FSIMAGE_MERGE_FSIMAGE missing: {}", p.display());
        return;
    }
    let ns = fsimage::load(&p).unwrap();
    assert!(ns.txid > 0 || ns.paths().iter().any(|(path, _)| path == "/"));
    assert!(ns
        .paths()
        .iter()
        .any(|(path, kind)| path == "/" && *kind == NodeKind::Directory));
}

#[test]
fn rejects_bad_magic() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fsimage_bad");
    std::fs::write(&path, b"NOTMAGIC").unwrap();
    let err = fsimage::load(&path).unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("magic") || msg.contains("HDFSIMG"),
        "unexpected error: {msg}"
    );
}
