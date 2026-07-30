# fsimage-merge (Rust)

Pure-Rust offline tool: given a NameNode storage directory, load the latest
`fsimage`, replay newer edit log segments in-memory, and write a new
checkpoint. **No JVM at build or runtime.** Protobuf schemas are vendored
under `proto/`.

## Build

Needs Rust + `protoc` on `PATH` (`brew install protobuf` on macOS).

```bash
cd hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs
cargo build --release
```

Binary: `target/release/fsimage-merge`.

## Run

```bash
./target/release/fsimage-merge \
  --storage <namenode_storage_root|.../current> \
  [--output <dir>] [--force]
```

- `--storage` (required): NameNode storage root (contains `current/`) or `current/` itself.
- `--output` (optional): copy-then-merge into this path (must not sit inside `--storage`). Use `--force` to replace an existing output.
- Warns (does not fail) if `in_use.lock` is present.
- Prints workdir + final applied txid on success.

Example:

```bash
./target/release/fsimage-merge \
  --storage /path/to/namenode/current \
  --output  /path/to/namenode-result-rs \
  --force
```

Stop the NameNode (or ensure it is not writing the storage) before merging.

## Testing

Default suite is self-contained (tempdirs + synthetic bytes). No Java,
`HADOOP_HOME`, or absolute machine paths.

```bash
cargo test
cargo clippy --all-targets
```

### Optional live storage (still pure Rust)

Point at a real NameNode storage to exercise the binary end-to-end. Validation
uses this crate's own fsimage reader — not `hdfs oiv` or a Java baseline.

```bash
export FSIMAGE_MERGE_STORAGE=/path/to/namenode   # or .../current
cargo test --test merge_pseudo_cluster -- --nocapture
```

Optional single-file hooks:

| Env | Used by |
|-----|---------|
| `FSIMAGE_MERGE_STORAGE` | `merge_pseudo_cluster` |
| `FSIMAGE_MERGE_FSIMAGE` | `fsimage_read` / `fsimage_write_roundtrip` |
| `FSIMAGE_MERGE_EDITS` | `edits_opcodes` |

Unset → tests print `skip:` and pass.

## Format / opcode support (Phase A)

`layoutVersion = -66`, uncompressed fsimage only (set `FileSummary.codec` → error).

**FsImage sections:** `FileSummary`, `NS_INFO`, `INodeSection`,
`INodeDirectorySection`; minimal `STRING_TABLE` stub on save. Symlinks are
modeled (`INode::Symlink`). Other standalone sections (SECRET_MANAGER,
snapshot, cache, EC) are still omitted from writeback (Phase C).

**Edit log opcodes 0–52** are field-decoded (Hadoop 3.3.1). Opcode `>52`
except `0xFF` (`OP_INVALID`) hard-fails.

| Class | Opcodes | Behavior |
|-------|---------|----------|
| Path / inode | 0–4, 7–10, 13–17, 22, 25, 31–33, 45–48 | Applied to `Namespace` |
| Segment markers | 23–24 | No-op |
| Obsolete | 5, 6, 11, 12 | Decoded/skipped safely |
| Security | 18–21 | Decoded into `Extras` (tokens + master keys) |
| Snapshots | 26–30 | Decoded into `Extras.snapshots` |
| Cache | 34–39 | Decoded into `Extras.cache_ops` |
| ACL / xattr | 40, 43–44 | Decoded into `Extras` (protobuf delimited) |
| Rolling upgrade | 41–42 | Decoded into `Extras` flags |
| EC policies | 49–52 | Decoded into `Extras.ec_policies` |

Owner/group, quotas, storage policy, and leases use path side tables until
STRING_TABLE / section writeback in later phases.

## Non-goals (still)

Full NameNode semantics (HA, JournalNodes), byte-exact parity with live
`saveNamespace`, and fsimage section writeback for SECRET_MANAGER / snapshot /
cache / EC (Phase B/C/D).
