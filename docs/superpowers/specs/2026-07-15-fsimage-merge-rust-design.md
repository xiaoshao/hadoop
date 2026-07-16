# FsImage Merge — Pure Rust Offline Tool (Design)

**Date:** 2026-07-15  
**Status:** Approved for planning (pending user review of this file)  
**Related Java tool:** `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/.../FsImageMergeTool.java`

## Goal

Replace the *behavior* of `FsImageMergeTool` with a **pure Rust** CLI that:

1. Loads the latest fsimage from a NameNode storage directory
2. Replays all finalized edits (and in-progress segment if present)
3. Writes a new fsimage checkpoint

**No Java / JVM at runtime.** The Java tool may remain in-tree for comparison; this project does not call it.

## Non-goals (MVP)

- Full NameNode semantics (HA, JournalNode, snapshots, EC policies, encryption zones, full quota machinery, cache directives, etc.)
- Byte-identical fsimage output vs Java `saveNamespace`
- Supporting every edit opcode in HDFS 3.3.6
- Silent skipping of unknown opcodes

## Success criteria

Given storage  
`/Users/zwshao/hadoop/run/pseudo-hdfs/namenode/current`  
and Java baseline under  
`.../namenode/result/current/fsimage_*60951` (or re-run Java merge for a fresh baseline):

1. Rust merge completes with exit code 0
2. Output is loadable by Hadoop 3.3.6 (`hdfs oiv` and/or NameNode start against a copy)
3. **Content match** with Java baseline: inode path set, file vs directory types.
   The final applied txid is allowed to be exactly `java_txid - 2`: Java's
   `loadFromDisk`/`saveNamespace` opens and then closes its own edit log
   segment around the merge (2 extra txids) that this offline tool never
   creates; this delta is approved and does not indicate missing content.
4. **Not required:** MD5 / byte-for-byte equality with Java fsimage

## Delivery

| Item | Choice |
|------|--------|
| Location | `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs/` inside this Hadoop repo |
| Artifact | Standalone binary `fsimage-merge` |
| Approach | Offline in-memory merge engine (subset of formats/opcodes) |

## Architecture

### Data flow

```text
--storage [--output] [--force]
        │
        ▼
normalize storage root (directory that contains current/)
        │
        ▼
optional: copy storage → --output (work dir)
        │
        ▼
read VERSION; select latest fsimage_*
        │
        ▼
parse fsimage → in-memory Namespace
        │
        ▼
replay edits_* + edits_inprogress_* in txid order
        │
        ▼
write fsimage_<txid> + .md5; update seen_txid / VERSION as needed
```

### Modules

| Module | Responsibility |
|--------|----------------|
| `cli` | Parse `--storage` / `--output` / `--force` / `--help` |
| `storage` | Layout validation, optional copy, pick latest image, list edit segments, lock warning |
| `fsimage` | Read/write Protobuf fsimage (3.3.6 / layoutVersion -66) |
| `edits` | Parse edit segments; dispatch supported opcodes |
| `namespace` | Minimal inode tree (dirs, files, blocks, genstamp / last block id counters) |
| `checkpoint` | Persist new image + companion metadata files |

### Dependency on protos

Generate Rust types from in-repo:

- `hadoop-hdfs-project/hadoop-hdfs/src/main/proto/fsimage.proto`
- Required imports (`hdfs.proto`, `acl.proto`, `xattr.proto`, and whatever they pull in)

Use `prost` / `prost-build`. Prefer generating from these files rather than hand-maintaining duplicate message defs.

## Format scope (MVP)

**Target:** Hadoop **3.3.6**, `layoutVersion = -66`.

### FsImage

- **Must implement:** `FileSummary`, `NameSystemSection` (`NS_INFO`), `INodeSection`, `INodeDirectorySection`
- **Other sections** present in sample images (Snapshot, EC, Cache, Secret, UC, Reference, …): write empty/minimal equivalent so NameNode loads; no complex semantics in MVP
- **Compression:** uncompressed only for MVP; if `FileSummary.codec` is set, fail with a clear error

### Edit log opcodes (required)

Derived from real stress-test edits under the local pseudo cluster:

| Opcode | Role |
|--------|------|
| `OP_START_LOG_SEGMENT` / `OP_END_LOG_SEGMENT` | Segment boundaries |
| `OP_MKDIR` | Create directory |
| `OP_ADD` / `OP_CLOSE` / `OP_ADD_BLOCK` | Create file / finalize / add block |
| `OP_ALLOCATE_BLOCK_ID` / `OP_SET_GENSTAMP_V2` | Block id / generation stamp |
| `OP_RENAME_OLD` | Rename (e.g. put temp path) |
| `OP_DELETE` | Delete |

Any other opcode → **hard fail** with txid and opcode name.

## CLI

```bash
fsimage-merge --storage <namenode_storage_root|.../current> \
              [--output <dir>] [--force]
```

Behavior mirrors Java `FsImageMergeTool`:

- `--storage` required; accept storage root or the `current` directory itself
- `--output` optional; must differ from storage; copy-then-merge
- `--force` required to replace an existing output directory
- Success message on stdout; diagnostics on stderr

## Error handling

| Condition | Behavior |
|-----------|----------|
| Invalid layout / missing `VERSION` / no fsimage | Exit non-zero with clear message |
| `in_use.lock` present | Warn that NameNode may be running; MVP continues after warning (document risk) |
| Missing edit segment / txid gap | Fail |
| Unsupported opcode | Fail with txid + opcode |
| Output exists without `--force` | Fail |
| Written image MD5 mismatch | Fail |

## Testing

1. **Unit:** opcode decode; namespace mkdir/add/close/delete/rename; segment ordering; latest fsimage selection
2. **Integration (gate):** merge  
   `/Users/zwshao/hadoop/run/pseudo-hdfs/namenode/current`  
   → compare via `hdfs oiv` against Java baseline (paths + final txid)
3. **Smoke:** `--output` + `--force` leaves original `current` unmodified
4. **Negative:** fixture with unknown opcode → non-zero exit

## Build / run (planned)

```bash
cd hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs
cargo build --release
./target/release/fsimage-merge \
  --storage /Users/zwshao/hadoop/run/pseudo-hdfs/namenode/current \
  --output  /Users/zwshao/hadoop/run/pseudo-hdfs/namenode/result-rs \
  --force
```

## Implementation order (high level)

1. Scaffold crate + CLI + storage path normalization/copy
2. FsImage reader (required sections) → namespace
3. Edit replay for required opcodes
4. FsImage writer + MD5 + seen_txid
5. Integration test vs Java baseline on pseudo-hdfs data
6. README with build/run/acceptance steps

## Out of scope for later phases (explicit)

- Additional opcodes as encountered in other clusters
- Compressed fsimage
- Snapshot / EC / encryption / HA journals
- Bit-exact parity with Java `FSImage.saveNamespace`
