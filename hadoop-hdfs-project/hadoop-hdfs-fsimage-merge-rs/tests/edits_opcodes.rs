use std::path::PathBuf;

use fsimage_merge::edits;
use fsimage_merge::error::MergeError;
use fsimage_merge::namespace::Namespace;

#[test]
fn replay_delete_segment_from_pseudo_cluster() {
    let path = PathBuf::from(
        "/Users/zwshao/hadoop/run/pseudo-hdfs/namenode/current/edits_0000000000000060946-0000000000000060948",
    );
    if !path.exists() {
        eprintln!("skip: pseudo edits missing");
        return;
    }
    let mut ns = Namespace::empty();
    // Pre-seed /stress-editlog directory so DELETE applies.
    ns.mkdir("/stress-editlog", 0o755, 1).unwrap();
    edits::replay_segment(&mut ns, &path).unwrap();
    assert!(!ns.paths().iter().any(|(p, _)| p == "/stress-editlog"));
    assert_eq!(ns.txid, 60948);
}

/// Byte-for-byte hand-built segment: header + one op with opcode 0x7F, which
/// is not a recognized MVP opcode.
#[test]
fn unknown_opcode_hard_fails() {
    let mut bytes = (-66i32).to_be_bytes().to_vec(); // layoutVersion
    bytes.extend(0i32.to_be_bytes()); // layout flags length = 0
    bytes.push(0x7F); // unknown opcode
    bytes.extend(12i32.to_be_bytes()); // length = 4 + 8 + 0 body bytes
    bytes.extend(9u64.to_be_bytes()); // txid
    bytes.extend(0i32.to_be_bytes()); // checksum (unchecked)

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("edits_test");
    std::fs::write(&path, &bytes).unwrap();

    let mut ns = Namespace::empty();
    let err = edits::replay_segment(&mut ns, &path).unwrap_err();
    match err {
        MergeError::UnsupportedOpcode { opcode, txid } => {
            assert_eq!(opcode, 0x7F);
            assert_eq!(txid, 9);
        }
        other => panic!("expected UnsupportedOpcode, got {other:?}"),
    }
}
