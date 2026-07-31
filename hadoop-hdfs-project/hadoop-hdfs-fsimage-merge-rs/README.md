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

## Format / opcode support (MVP)

`layoutVersion = -66`, uncompressed fsimage only (set `FileSummary.codec` → error).

**FsImage sections:** `FileSummary`, `NS_INFO`, `INodeSection`,
`INodeDirectorySection`; minimal `STRING_TABLE` stub on save. Other sections
omitted (loaders skip absent sections).

**Edit log opcodes** (any other → hard fail with txid + opcode):

| Opcode | Value | Role |
|--------|-------|------|
| `OP_ADD` | 0 | Create file |
| `OP_RENAME_OLD` | 1 | Rename |
| `OP_DELETE` | 2 | Delete |
| `OP_MKDIR` | 3 | Create directory |
| `OP_CLOSE` | 9 | Finalize file |
| `OP_END_LOG_SEGMENT` | 23 | Segment boundary |
| `OP_START_LOG_SEGMENT` | 24 | Segment boundary |
| `OP_SET_GENSTAMP_V2` | 31 | Generation-stamp counter |
| `OP_ALLOCATE_BLOCK_ID` | 32 | Last-block-id counter |
| `OP_ADD_BLOCK` | 33 | Append block under construction |

## Non-goals

Full NameNode semantics (HA, JournalNodes, snapshots, EC, encryption zones,
full quotas, cache directives), byte-exact parity with a live NameNode
`saveNamespace`, and every edit opcode.
