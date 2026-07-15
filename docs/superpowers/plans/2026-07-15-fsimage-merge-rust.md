# FsImage Merge Rust Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a pure-Rust CLI `fsimage-merge` that offline-merges HDFS 3.3.6 fsimage + edits into a new checkpoint, matching Java `FsImageMergeTool` behavior on the local pseudo-cluster data (content/txid match, not byte-identical).

**Architecture:** Single Cargo package under `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs/` with modules `cli`, `storage`, `namespace`, `edits`, `fsimage`, `checkpoint`. Load latest fsimage → replay edits into an in-memory inode tree → write uncompressed Protobuf fsimage + md5 + `seen_txid`.

**Tech Stack:** Rust 1.93+ (edition 2021), `clap`, `anyhow`/`thiserror`, `prost`/`prost-build`, `bytes`, `md-5`, `walkdir`/`fs_extra`, `tracing`/`tracing-subscriber`. Protos generated from in-repo `fsimage.proto` (+ imports).

**Spec:** `docs/superpowers/specs/2026-07-15-fsimage-merge-rust-design.md`

## Global Constraints

- Runtime: **no JVM / no Java** — pure Rust binary only
- Target layout: Hadoop **3.3.6**, `layoutVersion = -66`
- Unsupported edit opcode → **hard fail** (never skip)
- FsImage compression: uncompressed only; if codec set → fail
- CLI flags: `--storage` (required), `--output` (optional), `--force`
- Acceptance storage: `/Users/zwshao/hadoop/run/pseudo-hdfs/namenode/current`
- Java baseline for compare: `.../namenode/result/current/fsimage_*` (or re-run Java merge)
- Success = NameNode/`hdfs oiv` loadable + matching **txid / path set / file-vs-dir**; not MD5 equality

## File Structure

```text
hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs/
  Cargo.toml
  build.rs                          # prost-build from ../../hadoop-hdfs/src/main/proto + client protos
  README.md
  src/
    main.rs                         # entry → cli::run
    lib.rs                          # pub mod exports
    cli.rs                          # clap Args + orchestration
    error.rs                        # thiserror types
    storage.rs                      # normalize root, copy, list images/edits, lock warn
    namespace.rs                    # INode tree + counters
    edits/
      mod.rs                        # segment iterator + replay
      format.rs                     # binary header / op framing
      opcodes.rs                    # opcode enum + decode for MVP set
    fsimage/
      mod.rs                        # load/save API
      reader.rs                     # MAGIC + sections + FileSummary
      writer.rs                     # write sections + summary + md5
    checkpoint.rs                   # saveNamespace-equivalent glue
  tests/
    storage_layout.rs
    namespace_ops.rs
    edits_opcodes.rs
    merge_pseudo_cluster.rs         # #[ignore] unless env/data present — or always run if path exists
```

Reference Java (read-only, do not modify):

- `hadoop-hdfs-fsimage-merge/.../FsImageMergeTool.java`
- `hadoop-hdfs/src/main/proto/fsimage.proto`
- `hadoop-hdfs/.../FSImageFormatProtobuf.java`, `FSImageUtil.java`
- `hadoop-hdfs/.../EditLogFileInputStream.java`, `FSEditLogOp.java`, `FSEditLogOpCodes.java`

---

### Task 1: Scaffold crate + CLI skeleton

**Files:**
- Create: `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs/Cargo.toml`
- Create: `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs/src/main.rs`
- Create: `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs/src/lib.rs`
- Create: `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs/src/cli.rs`
- Create: `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs/src/error.rs`
- Create: `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs/tests/cli_help.rs`

**Interfaces:**
- Consumes: nothing
- Produces: `cli::Args { storage: PathBuf, output: Option<PathBuf>, force: bool }`, `cli::run() -> anyhow::Result<()>`, `error::MergeError`

- [ ] **Step 1: Write failing CLI help test**

```rust
// tests/cli_help.rs
use assert_cmd::Command;

#[test]
fn help_lists_storage_flag() {
    let mut cmd = Command::cargo_bin("fsimage-merge").unwrap();
    cmd.arg("--help");
    cmd.assert()
        .success()
        .stdout(predicates::str::contains("--storage"));
}
```

Add to `Cargo.toml` `[dev-dependencies]`: `assert_cmd`, `predicates`.

- [ ] **Step 2: Run test to verify it fails**

Run: `cd hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs && cargo test --test cli_help`
Expected: FAIL (no package / no binary)

- [ ] **Step 3: Scaffold package and CLI**

`Cargo.toml` package name `fsimage-merge`, binary name `fsimage-merge`, deps: `clap` (derive), `anyhow`, `thiserror`, `tracing`, `tracing-subscriber`.

```rust
// src/error.rs
use thiserror::Error;
use std::path::PathBuf;

#[derive(Debug, Error)]
pub enum MergeError {
    #[error("not a NameNode storage root or current/: {0}")]
    InvalidStorage(PathBuf),
    #[error("output exists (use --force): {0}")]
    OutputExists(PathBuf),
    #[error("unsupported edit opcode {opcode} at txid {txid}")]
    UnsupportedOpcode { opcode: u8, txid: u64 },
    #[error("compressed fsimage not supported (codec={0})")]
    CompressedImage(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Other(#[from] anyhow::Error),
}
```

```rust
// src/cli.rs
use clap::Parser;
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(name = "fsimage-merge", about = "Offline merge fsimage + edits (HDFS 3.3.6)")]
pub struct Args {
    #[arg(long)]
    pub storage: PathBuf,
    #[arg(long)]
    pub output: Option<PathBuf>,
    #[arg(long, default_value_t = false)]
    pub force: bool,
}

pub fn run() -> anyhow::Result<()> {
    let args = Args::parse();
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();
    // Task 2+ will implement merge; for now require --storage exists
    if !args.storage.exists() {
        anyhow::bail!("storage path does not exist: {}", args.storage.display());
    }
    println!("FsImage merge CLI scaffold OK for: {}", args.storage.display());
    Ok(())
}
```

Wire `main.rs` → `fsimage_merge::cli::run()`.

- [ ] **Step 4: Run test to verify it passes**

Run: `cargo test --test cli_help`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs
git commit -m "feat(fsimage-merge-rs): scaffold crate and CLI"
```

---

### Task 2: Storage layout normalize / copy / discover

**Files:**
- Create: `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs/src/storage.rs`
- Create: `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs/tests/storage_layout.rs`
- Modify: `src/lib.rs` (pub mod storage)
- Modify: `Cargo.toml` — add `fs_extra` (or implement copy with `std::fs` recursively)

**Interfaces:**
- Consumes: `MergeError`
- Produces:
  - `storage::normalize_storage_root(path: &Path) -> Result<PathBuf, MergeError>`
  - `storage::prepare_workdir(storage: &Path, output: Option<&Path>, force: bool) -> Result<PathBuf, MergeError>`
  - `storage::list_fsimages(current: &Path) -> Result<Vec<PathBuf>, MergeError>`
  - `storage::latest_fsimage(current: &Path) -> Result<PathBuf, MergeError>`
  - `storage::list_edit_segments(current: &Path) -> Result<Vec<EditSegment>, MergeError>`
  - `EditSegment { path: PathBuf, start_txid: u64, end_txid: Option<u64>, in_progress: bool }`
  - `storage::warn_if_locked(storage_root: &Path)`

- [ ] **Step 1: Write failing storage tests**

```rust
// tests/storage_layout.rs
use fsimage_merge::storage::{latest_fsimage, list_edit_segments, normalize_storage_root};
use std::fs;
use tempfile::tempdir;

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
```

Dev-dep: `tempfile`.

- [ ] **Step 2: Run tests — expect FAIL**

Run: `cargo test --test storage_layout`
Expected: FAIL (module missing)

- [ ] **Step 3: Implement `storage.rs`**

Match Java `FsImageMergeTool.normalizeStorageRoot`: if path contains `current/` child → root; if path named `current` → parent.

Parse fsimage names with regex `^fsimage_(\d{19})$` (ignore `.md5`).

Parse edits: `^edits_(\d{19})-(\d{19})$` and `^edits_inprogress_(\d{19})$`.

`prepare_workdir`: if no output → return storage root; if output == storage → error; if output exists && !force → `OutputExists`; if force → remove dir; copy storage root to output (include `current/`, `in_use.lock` optional).

`warn_if_locked`: if `storage_root/in_use.lock` or `current/../in_use.lock` exists, `tracing::warn!(...)`.

- [ ] **Step 4: Run tests — expect PASS**

Run: `cargo test --test storage_layout`

- [ ] **Step 5: Commit**

```bash
git add hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs
git commit -m "feat(fsimage-merge-rs): storage layout discovery and workdir copy"
```

---

### Task 3: In-memory namespace model

**Files:**
- Create: `src/namespace.rs`
- Create: `tests/namespace_ops.rs`
- Modify: `src/lib.rs`

**Interfaces:**
- Consumes: nothing from edits/fsimage yet
- Produces:
  - `struct Namespace { root: INodeId, inodes: HashMap<INodeId, INode>, next_id hints..., genstamp_v2: u64, last_block_id: u64, txid: u64 }`
  - `enum INode { Directory { name, children: BTreeMap<String, INodeId>, mtime, permission }, File { name, blocks: Vec<Block>, mtime, atime, permission, replication, ... } }`
  - `struct Block { id: u64, genstamp: u64, num_bytes: u64 }`
  - Methods: `mkdir`, `add_file` (UC), `add_block`, `close_file`, `rename_old`, `delete`, `paths() -> BTreeSet<(String, NodeKind)>`

Keep fields minimal but enough to round-trip fsimage inode + directory sections for the pseudo cluster.

- [ ] **Step 1: Write failing namespace tests**

```rust
#[test]
fn mkdir_add_close_delete_roundtrip_paths() {
    let mut ns = Namespace::empty();
    ns.mkdir("/a", 0o755, 1).unwrap();
    ns.add_file("/a/f", /*replication*/1, /*perm*/0o644, /*mtime*/1).unwrap();
    ns.add_block("/a/f", Block { id: 1, genstamp: 1001, num_bytes: 3 }).unwrap();
    ns.close_file("/a/f").unwrap();
    assert!(ns.paths().contains(&("/a/f".into(), NodeKind::File)));
    ns.delete("/a/f", /*mtime*/2).unwrap();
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
```

- [ ] **Step 2: Run — expect FAIL**

- [ ] **Step 3: Implement `namespace.rs`** with path resolution from root (`INodeId(0)` or 16385 as in HDFS — prefer allocating ids consistently with loaded image later; for unit tests start empty with id allocator).

- [ ] **Step 4: Run — expect PASS**

- [ ] **Step 5: Commit**

```bash
git commit -am "feat(fsimage-merge-rs): in-memory namespace mkdir/add/rename/delete"
```

---

### Task 4: Edit log binary framing + MVP opcodes

**Files:**
- Create: `src/edits/mod.rs`
- Create: `src/edits/format.rs`
- Create: `src/edits/opcodes.rs`
- Create: `tests/edits_opcodes.rs`
- Create: `tests/fixtures/` (optional tiny synthetic edits bytes) OR read real segment from pseudo-hdfs if present

**Interfaces:**
- Consumes: `Namespace`, `MergeError`
- Produces:
  - `edits::replay_segment(ns: &mut Namespace, path: &Path) -> Result<(), MergeError>`
  - `edits::replay_all(ns: &mut Namespace, segs: &[EditSegment]) -> Result<(), MergeError>`
  - Opcode decoders for: `OP_START_LOG_SEGMENT(28)`, `OP_END_LOG_SEGMENT(29)` — verify exact byte values from `FSEditLogOpCodes.java`; `OP_ADD(0)`, `OP_RENAME_OLD(1)`, `OP_DELETE(2)`, `OP_MKDIR(3)`, `OP_CLOSE(9)`, `OP_SET_GENSTAMP_V2(31)`, `OP_ALLOCATE_BLOCK_ID(32)`, `OP_ADD_BLOCK(33)` (confirm codes in that Java enum before coding)

**Critical reference:** Implement field order by reading the corresponding `*Op.readFields` / `FSEditLogOp` subclasses in Java for layout -66. Do not guess.

- [ ] **Step 1: Confirm opcode numeric values**

Run:

```bash
rg -n "OP_ADD|OP_RENAME_OLD|OP_DELETE|OP_MKDIR|OP_CLOSE|OP_SET_GENSTAMP_V2|OP_ALLOCATE_BLOCK_ID|OP_ADD_BLOCK|OP_START_LOG_SEGMENT|OP_END_LOG_SEGMENT|OP_INVALID" \
  hadoop-hdfs-project/hadoop-hdfs/src/main/java/org/apache/hadoop/hdfs/server/namenode/FSEditLogOpCodes.java
```

Record the `(byte)` values into `opcodes.rs` constants.

- [ ] **Step 2: Write failing test using a real small segment**

```rust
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
    // Pre-seed /stress-editlog directory so DELETE applies
    ns.mkdir("/stress-editlog", 0o755, 1).unwrap();
    edits::replay_segment(&mut ns, &path).unwrap();
    assert!(!ns.paths().iter().any(|(p, _)| p == "/stress-editlog"));
}
```

Also add unit test that unknown opcode `0x7F` returns `MergeError::UnsupportedOpcode`.

- [ ] **Step 3: Run — expect FAIL**

- [ ] **Step 4: Implement reader**

Segment file format (layout -66):

1. First 4 bytes: big-endian `i32` layout version (`-66`)
2. Repeated: opcode `u8`; if `OP_INVALID (0xFF)` stop; else decode body per op class
3. Txid is part of each op body (see Java `FSEditLogOp`)

Apply each op to `Namespace`. Update `ns.txid` to last applied.

`replay_all`: sort segments by `start_txid`; verify continuity against last image txid + 1 when called from checkpoint (Task 6).

- [ ] **Step 5: Run — expect PASS**

- [ ] **Step 6: Commit**

```bash
git commit -am "feat(fsimage-merge-rs): edit log replay for MVP opcodes"
```

---

### Task 5: Prost codegen + fsimage reader

**Files:**
- Create: `build.rs`
- Create: `src/fsimage/mod.rs`
- Create: `src/fsimage/reader.rs`
- Modify: `Cargo.toml` (`prost`, `prost-types`, `bytes`; build-deps `prost-build`, `protobuf-src` if needed)
- Create: `tests/fsimage_read.rs`

**Interfaces:**
- Consumes: `Namespace`
- Produces: `fsimage::load(path: &Path) -> Result<Namespace, MergeError>`

On-disk layout (from `fsimage.proto` comments / `FSImageUtil`):

```text
MAGIC "HDFSIMG1" | SECTION bytes... | FileSummary (delimited) | summary_length u32 BE
```

- [ ] **Step 1: Wire `build.rs` to compile protos**

Include paths:

- `../hadoop-hdfs/src/main/proto/fsimage.proto`
- `../hadoop-hdfs-client/src/main/proto` (hdfs.proto, acl.proto, xattr.proto, …)

If `protoc` missing, use `protobuf-src` or document `brew install protobuf`.

- [ ] **Step 2: Write failing read test**

```rust
#[test]
fn load_pseudo_fsimage_540() {
    let p = PathBuf::from(
        "/Users/zwshao/hadoop/run/pseudo-hdfs/namenode/current/fsimage_0000000000000000540",
    );
    if !p.exists() { return; }
    let ns = fsimage::load(&p).unwrap();
    assert!(ns.paths().iter().any(|(p, _)| p == "/user" || p == "/tmp" || p.starts_with('/')));
    assert_eq!(ns.txid, 540);
}
```

- [ ] **Step 3: Run — expect FAIL**

- [ ] **Step 4: Implement reader**

1. Verify MAGIC
2. Read FileSummary from end (last 4 bytes = length)
3. If `codec` present → `MergeError::CompressedImage`
4. Load `NS_INFO` → set genstamp / last block id / txid / namespaceId
5. Load `INODE` section → populate inodes
6. Load `INODE_DIR` section → wire children
7. Ignore other sections for MVP load (or store opaque bytes for later rewrite)

Map permission long format per proto comment: `[0:24) user : [24:48) group : [48:64) mode` (big-endian 64-bit) — match Java `PermissionStatus` serialization used in fsimage.

- [ ] **Step 5: Run — expect PASS**

- [ ] **Step 6: Commit**

```bash
git commit -am "feat(fsimage-merge-rs): read uncompressed protobuf fsimage"
```

---

### Task 6: FsImage writer + checkpoint glue

**Files:**
- Create: `src/fsimage/writer.rs`
- Create: `src/checkpoint.rs`
- Create: `tests/fsimage_write_roundtrip.rs`
- Modify: `src/cli.rs` to call full pipeline

**Interfaces:**
- Consumes: `Namespace`, `storage::*`, `edits::*`, `fsimage::load`
- Produces:
  - `fsimage::save(path: &Path, ns: &Namespace) -> Result<(), MergeError>` (writes image + `path.md5`)
  - `checkpoint::merge_workdir(storage_root: &Path) -> Result<u64, MergeError>` → returns final txid
  - `cli::run` performs prepare_workdir → merge_workdir → print success

Writer requirements:

- Uncompressed sections for at least `NS_INFO`, `INODE`, `INODE_DIR`
- Emit empty/minimal stubs for other section names NameNode expects if required for load (validate with `hdfs oiv` in Task 7)
- MD5 file format: match Hadoop (`MD5Hash` hex + space + filename line) — read an existing `.md5` beside fsimage_540 and mirror exactly

After save: write `seen_txid` as decimal string of last txid; leave `VERSION` unchanged unless Java tool updates it (compare Java output `result/current/VERSION`).

- [ ] **Step 1: Write failing roundtrip test**

```rust
#[test]
fn write_then_oiv_loadable_smoke() {
    // load fsimage_540, save to temp, ensure file starts with HDFSIMG1 and has .md5
}
```

- [ ] **Step 2: Implement writer + `checkpoint::merge_workdir`**

Algorithm:

1. `latest = latest_fsimage(current)`
2. `ns = fsimage::load(latest)`
3. `segs = list_edit_segments(current)` filtered to `start_txid > ns.txid` (and inprogress)
4. `edits::replay_all(&mut ns, &segs)?`
5. Optionally start new empty segment bookkeeping in memory (txid+1) if needed for seen_txid parity — match Java baseline txid from acceptance (Java ended ~60952); document any off-by-one and align with `getCorrectLastAppliedOrWrittenTxId` semantics by reading Java `saveNamespace` side effects once
6. `fsimage::save(current.join(format!("fsimage_{:019}", ns.txid)), &ns)?`
7. Update `seen_txid`

- [ ] **Step 3: Wire CLI**

Replace scaffold message with real merge; on success:

```text
FsImage merge finished successfully for: <workdir>
```

- [ ] **Step 4: Unit/roundtrip tests PASS**

- [ ] **Step 5: Commit**

```bash
git commit -am "feat(fsimage-merge-rs): write checkpoint and wire merge CLI"
```

---

### Task 7: Integration acceptance vs Java baseline

**Files:**
- Create: `tests/merge_pseudo_cluster.rs`
- Create: `scripts/compare_oiv_paths.sh` (optional helper)
- Create: `README.md`

**Interfaces:** none new — black-box binary test

- [ ] **Step 1: Write integration test**

```rust
#[test]
fn merge_pseudo_cluster_matches_java_paths_and_txid() {
    let storage = PathBuf::from("/Users/zwshao/hadoop/run/pseudo-hdfs/namenode/current");
    let java_img = PathBuf::from(
        "/Users/zwshao/hadoop/run/pseudo-hdfs/namenode/result/current/fsimage_0000000000000060951",
    );
    if !storage.exists() || !java_img.exists() {
        eprintln!("skip: pseudo data missing");
        return;
    }
    let out = tempfile::tempdir().unwrap();
    // run fsimage_merge::checkpoint on a copied workdir (or CLI via assert_cmd)
    // Then:
    // - parse Rust output fsimage txid from filename
    // - run `hdfs oiv -p Delimited` or XML on both images and compare path columns
    // Assert path sets equal; assert rust txid == java txid OR document approved delta if saveNamespace adds trailing ops
}
```

Use env:

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 21)
export HADOOP_HOME=/Users/zwshao/hadoop/hadoop-dist/target/hadoop-3.3.6
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH"
```

Compare procedure:

```bash
hdfs oiv -i <image> -o /tmp/a.tsv -p Delimited
# cut path column, sort, diff
```

- [ ] **Step 2: Run merge manually once and fix gaps** (unsupported opcode, missing section, md5 format) until `hdfs oiv` works on Rust image

- [ ] **Step 3: Integration test PASS**

- [ ] **Step 4: Write README**

Include: build (`cargo build --release`), run example with `--storage/--output/--force`, acceptance commands, opcode support list, link to design spec.

- [ ] **Step 5: Commit**

```bash
git add hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs docs/superpowers/specs/2026-07-15-fsimage-merge-rust-design.md
git commit -m "feat(fsimage-merge-rs): accept pseudo-cluster merge vs Java baseline"
```

---

## Spec coverage checklist

| Spec requirement | Task |
|------------------|------|
| Pure Rust CLI, no JVM | 1, 6 |
| `--storage` / `--output` / `--force` | 1, 2, 6 |
| Normalize storage root / `current` | 2 |
| Copy-then-merge output | 2 |
| layout -66 fsimage read | 5 |
| Required edit opcodes | 4 |
| Hard fail unknown opcode | 4 |
| Uncompressed write + md5 | 6 |
| Content match acceptance | 7 |
| README | 7 |
| Lock warning | 2 |

## Placeholder / consistency review

- Opcode numeric values must be copied from `FSEditLogOpCodes.java` in Task 4 Step 1 (not hardcoded from memory in this plan’s prose).
- Final txid may differ by a few from “last applied edit” because Java `saveNamespace` finalizes segments; Task 6 Step 2 requires aligning with observed Java baseline, not inventing a new rule.
- No TBD left in task steps.
