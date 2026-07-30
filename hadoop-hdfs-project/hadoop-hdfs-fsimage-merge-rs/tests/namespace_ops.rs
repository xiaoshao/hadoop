use fsimage_merge::namespace::{Block, Namespace, NodeKind};

#[test]
fn mkdir_add_close_delete_roundtrip_paths() {
    let mut ns = Namespace::empty();
    ns.mkdir("/a", 0o755, 1).unwrap();
    ns.add_file("/a/f", /*replication*/ 1, /*perm*/ 0o644, /*mtime*/ 1)
        .unwrap();
    ns.add_block(
        "/a/f",
        Block {
            id: 1,
            genstamp: 1001,
            num_bytes: 3,
        },
    )
    .unwrap();
    ns.close_file("/a/f").unwrap();
    assert!(ns.paths().contains(&("/a/f".into(), NodeKind::File)));
    ns.delete("/a/f", /*mtime*/ 2).unwrap();
    assert!(!ns.paths().iter().any(|(p, _)| p == "/a/f"));
}

#[test]
fn rename_old_moves_path() {
    let mut ns = Namespace::empty();
    ns.mkdir("/a", 0o755, 1).unwrap();
    ns.add_file("/a/_COPYING_", 1, 0o644, 1).unwrap();
    ns.close_file("/a/_COPYING_").unwrap();
    ns.rename_old("/a/_COPYING_", "/a/f", 2).unwrap();
    assert!(ns.paths().contains(&("/a/f".into(), NodeKind::File)));
}
