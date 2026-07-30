# fsimage-merge (Rust)

A pure-Rust, JVM-free replacement for the *behavior* of the Java
`FsImageMergeTool` (`hadoop-hdfs-fsimage-merge`): given a NameNode storage
directory, load the latest `fsimage`, replay newer edit log segments into
it in-memory, and write out a new fsimage checkpoint.

Design doc:
[`docs/superpowers/specs/2026-07-15-fsimage-merge-rust-design.md`](../../docs/superpowers/specs/2026-07-15-fsimage-merge-rust-design.md).

## Build

Requires JDK 8 (Hadoop 3.3.1), a built HDFS dist for `HADOOP_HOME`, and a
`protoc` binary on `PATH` (fsimage.proto is compiled at build time via
`prost-build`); on macOS: `brew install protobuf`.

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 1.8)
export HADOOP_HOME=/Users/zwshao/hadoop/hadoop-dist/target/hadoop-3.3.1
mvn -pl :hadoop-hdfs-fsimage-merge -am package -DskipTests
cd hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs && cargo build --release
```

Binary: `target/release/fsimage-merge` (or the `$CARGO_TARGET_DIR`-relative
path if that env var is set).

## Run

```bash
fsimage-merge --storage <namenode_storage_root|.../current> \
              [--output <dir>] [--force]
```

- `--storage` (required): a NameNode storage root (the directory that
  contains `current/`) *or* the `current/` directory itself.
- `--output` (optional): merge into a copy of the storage under this path
  instead of in place. Must differ from `--storage` and **must not be inside**
  the storage tree (otherwise the copy would recurse into itself). Requires
  `--force` if the path already exists (it is removed and replaced).
- Warns (does not fail) if `in_use.lock` is present, since the MVP doesn't
  coordinate with a live NameNode.
- On success, prints the workdir and the final applied txid to stdout;
  diagnostics go to stderr.

Example, merging into a fresh copy **outside** the storage tree:

```bash
./target/release/fsimage-merge \
  --storage /Users/zwshao/hadoop/run/pseudo-hdfs/namenode/current \
  --output  /Users/zwshao/hadoop/run/pseudo-hdfs/namenode-result-rs \
  --force
```

## Testing

```bash
cargo test        # unit + integration, all fixture-dependent tests skip gracefully if data/tools are missing
cargo clippy --all-targets
```

### Acceptance vs. the Java baseline

`tests/merge_pseudo_cluster.rs` is the acceptance gate: it runs the real
`fsimage-merge` binary against the local pseudo-cluster storage
(`run/pseudo-hdfs/namenode/current`, not checked into git) and compares the
result to a Java `FsImageMergeTool` baseline
(`run/pseudo-hdfs/namenode/result/current/fsimage_0000000000000000636`)
using the real Hadoop 3.3.1 `hdfs oiv` tool. It needs JDK 8 and a built
Hadoop 3.3.1 distribution:

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 1.8)
export HADOOP_HOME=/Users/zwshao/hadoop/hadoop-dist/target/hadoop-3.3.1
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH"

cargo test --test merge_pseudo_cluster -- --nocapture
```

If the fixture data or `hdfs`/`JAVA_HOME` aren't available, the tests print
a `skip:` message and pass trivially rather than failing the build.

What it asserts:

1. **Path set + kind match:** every inode path and its file-vs-directory
   kind (`hdfs oiv -p Delimited`, `Path` + `Permission[0]` columns) in the
   Rust output equals the Java baseline's — reproduced manually below.
2. **Approved txid delta:** the Rust image's txid is exactly
   `java_txid - 2` (pinned to `634` vs. Java's `636` for this fixture)
   — see "Txid delta vs. Java" below; this is intentional, not a bug.
3. **Storage isolation smoke test:** running with `--output` + `--force`
   leaves the original storage's `current/` file listing and sizes
   unchanged (verified via a recursive file-size snapshot before/after;
   this checks presence/size per file, not byte-for-byte content).

Manual reproduction of the path/kind comparison:

```bash
hdfs oiv -i <rust_output>/current/fsimage_0000000000000000634 -o /tmp/rust.tsv -p Delimited
hdfs oiv -i .../namenode/result/current/fsimage_0000000000000000636         -o /tmp/java.tsv -p Delimited
diff <(cut -f1 /tmp/rust.tsv | sort) <(cut -f1 /tmp/java.tsv | sort)   # paths
```

### Txid delta vs. Java

Java's `FsImageMergeTool` drives a full NameNode load + save
(`FSNamesystem.loadFromDisk` + `FSImage.saveNamespace`), which *opens* a new
edit log segment while loading and *closes* it again while saving —
`OP_START_LOG_SEGMENT` / `OP_END_LOG_SEGMENT` at two extra txids beyond
whatever was actually in the input edits. This Rust tool is a pure offline
merge: it never opens or writes edit log segments, so it stops at the last
txid genuinely present in the input and is consistently **2 txids behind**
the Java baseline on data with a dangling in-progress segment (the common
case). Not required for acceptance: byte-identical fsimage output, or
matching this delta to zero.

## Format / opcode support (MVP)

Target: Hadoop **3.3.1**, `layoutVersion = -66`, uncompressed fsimage only
(a set `FileSummary.codec` fails with a clear error).

**FsImage sections:** `FileSummary`, `NS_INFO`, `INodeSection`,
`INodeDirectorySection` are read/written; a minimal `STRING_TABLE` stub is
written on save so `hdfs oiv` resolves owner/group names. All other
sections (`SECRET_MANAGER`, `CACHE_MANAGER`, `ERASURE_CODING`, `SNAPSHOT*`,
`INODE_REFERENCE`, `FILES_UNDERCONSTRUCTION`, ...) are not read or written
— confirmed against `FSImageFormatProtobuf.Loader` that absent sections are
simply skipped, not an error.

**Edit log opcodes** (any other opcode → hard fail with txid + opcode name):

| Opcode | Value | Role |
|--------|-------|------|
| `OP_ADD` | 0 | Create file (or reopen for append — not supported) |
| `OP_RENAME_OLD` | 1 | Rename |
| `OP_DELETE` | 2 | Delete |
| `OP_MKDIR` | 3 | Create directory |
| `OP_CLOSE` | 9 | Finalize file |
| `OP_END_LOG_SEGMENT` | 23 | Segment boundary (no-op) |
| `OP_START_LOG_SEGMENT` | 24 | Segment boundary (no-op) |
| `OP_SET_GENSTAMP_V2` | 31 | Update generation-stamp counter |
| `OP_ALLOCATE_BLOCK_ID` | 32 | Update last-block-id counter |
| `OP_ADD_BLOCK` | 33 | Append a block to a file under construction |

Opcode byte values and field layouts are taken directly from Hadoop 3.3.1's
`FSEditLogOpCodes.java` / `FSEditLogOp.java`.

## Non-goals

Full NameNode semantics (HA, JournalNodes, snapshots, EC policies,
encryption zones, quotas beyond "no quota", cache directives), byte-exact
parity with Java's `FSImage.saveNamespace`, and support for every opcode in
HDFS 3.3.1 — see the design doc for the full list.
