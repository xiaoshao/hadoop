use std::fs;
use std::path::PathBuf;

use fsimage_merge::fsimage;
use fsimage_merge::namespace::{Block, Namespace, NodeKind};
use md5::{Digest, Md5};

fn hex_digest(bytes: &[u8]) -> String {
    Md5::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

const PSEUDO_FSIMAGE_540: &str =
    "/Users/zwshao/hadoop/run/pseudo-hdfs/namenode/current/fsimage_0000000000000000540";

#[test]
fn write_then_oiv_loadable_smoke() {
    let p = PathBuf::from(PSEUDO_FSIMAGE_540);
    if !p.exists() {
        eprintln!("skip: pseudo fsimage missing");
        return;
    }
    let ns = fsimage::load(&p).unwrap();

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("fsimage_0000000000000000540");
    fsimage::save(&out, &ns).unwrap();

    let bytes = fs::read(&out).unwrap();
    assert!(bytes.starts_with(b"HDFSIMG1"));

    let md5_path = dir.path().join("fsimage_0000000000000000540.md5");
    assert!(md5_path.is_file());
    let md5_line = fs::read_to_string(&md5_path).unwrap();
    assert!(md5_line.ends_with(" *fsimage_0000000000000000540\n"));
    let hex = md5_line.split(' ').next().unwrap();
    assert_eq!(hex.len(), 32);
    assert!(hex.chars().all(|c| c.is_ascii_hexdigit()));

    // Our own reader must be able to load what we just wrote, and see the
    // same paths + txid as the source image (round trip).
    let reloaded = fsimage::load(&out).unwrap();
    assert_eq!(reloaded.txid, ns.txid);
    assert_eq!(reloaded.paths(), ns.paths());
}

#[test]
fn write_roundtrip_preserves_files_and_dirs() {
    let mut ns = Namespace::empty();
    ns.mkdir("/a", 0o755, 10).unwrap();
    ns.add_file("/a/f", 3, 0o644, 11).unwrap();
    ns.add_block(
        "/a/f",
        Block {
            id: 1,
            genstamp: 1001,
            num_bytes: 128,
        },
    )
    .unwrap();
    ns.close_file("/a/f").unwrap();

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("fsimage_0000000000000000001");
    fsimage::save(&out, &ns).unwrap();

    let reloaded = fsimage::load(&out).unwrap();
    assert_eq!(reloaded.paths(), ns.paths());
    assert!(reloaded
        .paths()
        .contains(&("/a".to_string(), NodeKind::Directory)));
    assert!(reloaded
        .paths()
        .contains(&("/a/f".to_string(), NodeKind::File)));
}

#[test]
fn md5_file_matches_written_bytes() {
    let ns = Namespace::empty();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("fsimage_0000000000000000000");
    fsimage::save(&out, &ns).unwrap();

    let bytes = fs::read(&out).unwrap();
    let expected_hex = hex_digest(&bytes);

    let md5_line =
        fs::read_to_string(dir.path().join("fsimage_0000000000000000000.md5")).unwrap();
    let hex = md5_line.split(' ').next().unwrap();
    assert_eq!(hex, expected_hex);
}
