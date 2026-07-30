# FsImage Merge — Port Java + Rust Tools to Hadoop 3.3.1 (Design)

**Date:** 2026-07-30  
**Status:** Pending user review  
**Approach:** A — new branch from `upsteam/branch-3.3.1`, copy merge modules, adapt, re-format pseudo-cluster  
**Related:** `docs/superpowers/specs/2026-07-15-fsimage-merge-rust-design.md` (3.3.6 baseline)

## Goal

On a clean Apache Hadoop **3.3.1** tree:

1. Ship **Java** offline merge (`hadoop-hdfs-fsimage-merge` / `FsImageMergeTool`)
2. Ship **Rust** offline merge (`hadoop-hdfs-fsimage-merge-rs` / `fsimage-merge`)
3. **Delete** existing 3.3.6 `run/pseudo-hdfs` data and **re-format** a 3.3.1 pseudo-cluster
4. Accept only when Rust merge **content-matches** a Java merge baseline on that new storage (same bar as 3.3.6)

## Non-goals

- Porting HubSpot / balancer / unrelated patches from `hubspot-3.3.6`
- Cherry-picking the full 3.3.6 commit history
- Byte-identical fsimage vs Java `saveNamespace`
- Expanding opcode / feature scope beyond the existing MVP
- Keeping or migrating 3.3.6 NameNode/DataNode storage directories

## Decisions (locked)

| Topic | Choice |
|-------|--------|
| Base | `upsteam/branch-3.3.1` |
| Branch name | `hubspot-3.3.1` |
| Port method | Copy merge modules + wire pom; minimal API/version edits |
| Success bar | Full content alignment (option 3) |
| Cluster data | Delete 3.3.6 `run/pseudo-hdfs` data; format fresh on 3.3.1 |
| Format note | NameNode `layoutVersion` is **-66** on both 3.3.1 and 3.3.6 |

## Delivery layout

| Item | Path / artifact |
|------|-----------------|
| Java module | `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/` |
| Java script | `.../bin/hdfs-merge-fsimage` |
| Rust crate | `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs/` |
| Reactor wire | `hadoop-hdfs-project/pom.xml` → `<module>hadoop-hdfs-fsimage-merge</module>` |
| Docs | Update version strings 3.3.6 → 3.3.1 in merge READMEs + this port spec; keep 2026-07-15 design as historical 3.3.6 record |

**Out of port scope:** any non-merge files touched on `hubspot-3.3.6` (e.g. balancer `Dispatcher.java`).

## Workflow

```text
hubspot-3.3.6 (unchanged)
        │
        │  copy merge sources only
        ▼
checkout -b hubspot-3.3.1 upsteam/branch-3.3.1
        │
        ├─ add Java + Rust merge modules
        ├─ pom version / parent = 3.3.1
        ├─ build HDFS dist + merge JAR + Rust binary
        ├─ rm -rf run/pseudo-hdfs/{namenode,datanode,namenode-result-rs,...}
        ├─ format + start 3.3.1 pseudo NN/DN under run/pseudo-hdfs/
        ├─ generate edits (stress script adapted to HADOOP_HOME=.../hadoop-3.3.1)
        ├─ Java merge → baseline under e.g. namenode-result/
        └─ Rust merge → namenode-result-rs/; compare vs Java (paths + types; txid ±2 OK)
```

## Adaptation checklist

1. **Maven:** module `pom.xml` parent/version `3.3.1`; artifact name may stay `hadoop-hdfs-fsimage-merge`
2. **Java compile:** fix any 3.3.1 NameNode / FSImage / edit-log API drift with the smallest possible changes so `FsImageMergeTool` still: load latest image → replay edits → write checkpoint
3. **Rust:** keep layoutVersion **-66**; regenerate prost types from **3.3.1** in-tree `fsimage.proto` (and imports) via existing `build.rs`
4. **Strings:** README / comments / stress script `HADOOP_HOME` → `hadoop-3.3.1`
5. **Tests:** point integration test storage paths at the new pseudo-cluster; regenerate Java baseline after format

## Pseudo-cluster data policy

- **Delete** under `run/pseudo-hdfs/`: at least `namenode/`, `datanode/`, `namenode-result-rs/`, and any other NN/DN result dirs from 3.3.6
- **Keep** (optional): helper scripts such as `stress-editlog.sh` after rewriting version paths
- **Create:** new storage via 3.3.1 `hdfs namenode -format` (and DN dirs as already used for local pseudo setup)
- **Populate:** enough mkdir/add/delete/rename edits for MVP opcodes (reuse adapted stress script or a smaller smoke load)
- NameNode must be **stopped** (or not writing) before merge runs

## Success criteria

1. Branch `hubspot-3.3.1` based on `branch-3.3.1` contains both merge modules
2. `mvn -pl :hadoop-hdfs-fsimage-merge -am package -DskipTests` succeeds on 3.3.1
3. `cargo test` / `cargo build --release` in `hadoop-hdfs-fsimage-merge-rs` succeeds
4. Fresh `run/pseudo-hdfs` storage shows `layoutVersion=-66` and was created by 3.3.1 format
5. Java merge exits 0 and writes a loadable fsimage
6. Rust merge exits 0; **content match** vs Java baseline:
   - inode path set
   - file vs directory types
   - final applied txid may be exactly `java_txid - 2` (Java `loadFromDisk`/`saveNamespace` open/close edit segment); same exception as 3.3.6 design
7. Not required: MD5 / byte-identical fsimage

## Risk / mitigation

| Risk | Mitigation |
|------|------------|
| Java API differences break `FsImageMergeTool` | Compile early; patch call sites only |
| Proto / opcode field drift vs 3.3.6 | Regenerate from 3.3.1 protos; fail hard on unknown opcodes |
| Leftover 3.3.6 disks confuse tests | Explicit delete before format; do not reuse old `VERSION`/blockpool |
| Dist build time | Prefer `-pl` scoped builds where possible; full dist only as needed for `HADOOP_HOME` |

## Implementation order (high level)

1. Create `hubspot-3.3.1` from `upsteam/branch-3.3.1`
2. Copy Java + Rust merge trees; wire `hadoop-hdfs-project/pom.xml`; bump versions/docs
3. Build Java merge module; fix 3.3.1 compile issues
4. Build/test Rust crate against 3.3.1 protos
5. Delete old pseudo-hdfs NN/DN data; format and start 3.3.1 cluster; generate edits
6. Run Java baseline + Rust merge; content-compare; fix gaps until criteria pass
7. Update READMEs / stress script for 3.3.1 paths

## Out of scope for later

- Multi-version support in one binary
- Compressed fsimage
- HA JournalNode merge
- Upstream contribution packaging
