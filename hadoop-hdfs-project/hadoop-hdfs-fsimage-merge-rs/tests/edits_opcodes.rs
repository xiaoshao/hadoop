use std::path::PathBuf;

use fsimage_merge::edits;
use fsimage_merge::error::MergeError;
use fsimage_merge::namespace::Namespace;

/// Optional: replay a real edit segment from `FSIMAGE_MERGE_EDITS`.
#[test]
fn replay_edits_from_env_if_set() {
    let Some(raw) = std::env::var_os("FSIMAGE_MERGE_EDITS") else {
        eprintln!("skip: set FSIMAGE_MERGE_EDITS to exercise live edit replay");
        return;
    };
    let path = PathBuf::from(raw);
    if !path.exists() {
        eprintln!("skip: FSIMAGE_MERGE_EDITS missing: {}", path.display());
        return;
    }
    let mut ns = Namespace::empty();
    // Best-effort seed so OP_DELETE of a common stress path can apply.
    let _ = ns.mkdir("/stress-editlog", 0o755, 1);
    let mut extras = fsimage_merge::extras::Extras::default();
    edits::replay_segment(&mut ns, &mut extras, &path).unwrap();
    assert!(ns.txid > 0);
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
    let mut extras = fsimage_merge::extras::Extras::default();
    let err = edits::replay_segment(&mut ns, &mut extras, &path).unwrap_err();
    match err {
        MergeError::UnsupportedOpcode { opcode, txid } => {
            assert_eq!(opcode, 0x7F);
            assert_eq!(txid, 9);
        }
        other => panic!("expected UnsupportedOpcode, got {other:?}"),
    }
}
