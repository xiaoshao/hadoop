# FsImage Merge 3.3.1 Port Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** On branch `hubspot-3.3.1` (from `upsteam/branch-3.3.1`), deliver Java + Rust fsimage-merge tools and pass content-alignment acceptance against a freshly formatted 3.3.1 pseudo-cluster.

**Architecture:** Copy the existing merge modules from `hubspot-3.3.6` into a clean 3.3.1 tree; bump Maven/docs to 3.3.1; regenerate Rust prost types from 3.3.1 protos; delete old `run/pseudo-hdfs` NN/DN data; format + stress a 3.3.1 cluster; run Java baseline then Rust merge and compare via `hdfs oiv`.

**Tech Stack:** Hadoop 3.3.1 (JDK **8** for build/run), Maven, Rust 1.93+ / Cargo, existing `hadoop-hdfs-fsimage-merge` + `hadoop-hdfs-fsimage-merge-rs`.

**Spec:** `docs/superpowers/specs/2026-07-30-fsimage-merge-3.3.1-port-design.md`

## Global Constraints

- Base branch: `upsteam/branch-3.3.1` → local branch name **`hubspot-3.3.1`**
- Do **not** port HubSpot/balancer/unrelated patches from `hubspot-3.3.6`
- NameNode `layoutVersion = -66` (same as 3.3.6)
- JDK for 3.3.1 build/runtime: **Java 8** (`JAVA_HOME=$(/usr/libexec/java_home -v 1.8)` or equivalent)
- Delete 3.3.6 storage under `run/pseudo-hdfs/` before format; do not reuse old `VERSION`/blockpool
- Acceptance: inode path set + file/dir types match; Rust txid may be exactly `java_txid - 2`
- Unsupported edit opcode → hard fail (unchanged MVP behavior)
- Keep `hubspot-3.3.6` branch intact

## File Structure

```text
# Brought from hubspot-3.3.6 (then adapted)
hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/          # Java tool
hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs/       # Rust CLI
docs/superpowers/specs/2026-07-30-fsimage-merge-3.3.1-port-design.md
docs/superpowers/plans/2026-07-30-fsimage-merge-3.3.1-port.md  # this file

# Modified on hubspot-3.3.1
hadoop-hdfs-project/pom.xml                             # add <module>hadoop-hdfs-fsimage-merge</module>
hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/pom.xml   # parent/version 3.3.1
…/fsimage-merge{,-rs}/README*                          # 3.3.6 → 3.3.1 paths
run/pseudo-hdfs/stress-editlog.sh                       # HADOOP_HOME → hadoop-3.3.1, JDK 8
hadoop-dist/target/hadoop-3.3.1/etc/hadoop/{core,hdfs}-site.xml  # after dist build

# Deleted / recreated
run/pseudo-hdfs/namenode/
run/pseudo-hdfs/datanode/
run/pseudo-hdfs/namenode-result-rs/
run/pseudo-hdfs/namenode/result/                         # Java baseline output (created by merge)
```

Source of truth for copy (read-only on `hubspot-3.3.6`):

- `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/`
- `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs/`
- design/plan docs under `docs/superpowers/`

---

### Task 1: Create `hubspot-3.3.1` and import merge trees

**Files:**
- Create branch: `hubspot-3.3.1` from `upsteam/branch-3.3.1`
- Restore from `hubspot-3.3.6`: merge modules + this plan + port design spec
- Modify: `hadoop-hdfs-project/pom.xml` (add module)
- Modify: `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/pom.xml` (version 3.3.1)

**Interfaces:**
- Consumes: merge sources on `hubspot-3.3.6`
- Produces: branch `hubspot-3.3.1` with both modules present and reactor wired

- [ ] **Step 1: Confirm remotes and save pointer to 3.3.6 tip**

```bash
cd /Users/zwshao/hadoop
git fetch upsteam branch-3.3.1
git rev-parse hubspot-3.3.6
git rev-parse upsteam/branch-3.3.1
```

Expected: both SHAs print; working tree may have untracked `run/` only.

- [ ] **Step 2: Create branch from 3.3.1**

```bash
git checkout -b hubspot-3.3.1 upsteam/branch-3.3.1
```

Expected: `pom.xml` shows `<version>3.3.1</version>`; merge module directories are **absent**.

- [ ] **Step 3: Import merge modules and docs from `hubspot-3.3.6`**

```bash
git checkout hubspot-3.3.6 -- \
  hadoop-hdfs-project/hadoop-hdfs-fsimage-merge \
  hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs \
  docs/superpowers/specs/2026-07-30-fsimage-merge-3.3.1-port-design.md \
  docs/superpowers/plans/2026-07-30-fsimage-merge-3.3.1-port.md
```

Do **not** checkout unrelated files (e.g. `Dispatcher.java`).

- [ ] **Step 4: Wire Maven module and bump Java module version**

In `hadoop-hdfs-project/pom.xml`, add after `hadoop-hdfs-client` (or beside other hdfs modules):

```xml
<module>hadoop-hdfs-fsimage-merge</module>
```

In `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/pom.xml`, set parent and project version to `3.3.1`:

```xml
  <parent>
    <groupId>org.apache.hadoop</groupId>
    <artifactId>hadoop-project</artifactId>
    <version>3.3.1</version>
    <relativePath>../../hadoop-project</relativePath>
  </parent>
  <artifactId>hadoop-hdfs-fsimage-merge</artifactId>
  <version>3.3.1</version>
```

- [ ] **Step 5: Commit import**

```bash
git add hadoop-hdfs-project/pom.xml \
  hadoop-hdfs-project/hadoop-hdfs-fsimage-merge \
  hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs \
  docs/superpowers/specs/2026-07-30-fsimage-merge-3.3.1-port-design.md \
  docs/superpowers/plans/2026-07-30-fsimage-merge-3.3.1-port.md
git commit -m "$(cat <<'EOF'
feat: import fsimage-merge Java and Rust onto Hadoop 3.3.1

EOF
)"
```

---

### Task 2: Build Java merge on 3.3.1 (fix compile)

**Files:**
- Possibly modify: `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/src/main/java/org/apache/hadoop/hdfs/server/namenode/FsImageMergeTool.java` (only if 3.3.1 API breaks compile)
- Modify: READMEs mentioning `3.3.6` / `hadoop-3.3.6` under the Java module

**Interfaces:**
- Consumes: Task 1 tree
- Produces: `hadoop-hdfs-fsimage-merge-3.3.1.jar`

- [ ] **Step 1: Set JDK 8 and compile merge module**

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 1.8)
export PATH="$JAVA_HOME/bin:$PATH"
java -version
cd /Users/zwshao/hadoop
mvn -pl :hadoop-hdfs-fsimage-merge -am package -DskipTests
```

Expected: `BUILD SUCCESS`; jar at  
`hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/target/hadoop-hdfs-fsimage-merge-3.3.1.jar`

If compile fails: fix **only** call sites in `FsImageMergeTool.java` (or its pom deps) to match 3.3.1 NameNode APIs; do not widen scope.

- [ ] **Step 2: Update Java module README version strings**

Replace `3.3.6` with `3.3.1` in  
`hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/README.txt` (artifact path line).

- [ ] **Step 3: Commit**

```bash
git add hadoop-hdfs-project/hadoop-hdfs-fsimage-merge
git commit -m "$(cat <<'EOF'
fix: build Java fsimage-merge against Hadoop 3.3.1

EOF
)"
```

---

### Task 3: Adapt and build Rust merge for 3.3.1 protos

**Files:**
- Modify: `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs/README.md` (3.3.6 → 3.3.1, `HADOOP_HOME` path)
- Modify: `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs/tests/merge_pseudo_cluster.rs` (default `HADOOP_HOME` → `.../hadoop-3.3.1`; comments)
- Modify only if needed: `build.rs`, `src/fsimage/*`, `src/edits/*` after regenerating protos

**Interfaces:**
- Consumes: 3.3.1 `hadoop-hdfs/.../proto/fsimage.proto` (+ imports) via existing `build.rs`
- Produces: `fsimage-merge` binary; unit tests green (integration may skip until Task 5–6 data exists)

- [ ] **Step 1: Run unit tests (non-fixture)**

```bash
cd /Users/zwshao/hadoop/hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs
cargo test --tests -- --skip merge_pseudo_cluster
```

Expected: PASS (or clear prost/compile errors to fix).

If `build.rs` cannot find protos relative to 3.3.1 layout, adjust proto include paths in `build.rs` to match actual 3.3.1 tree (paths should still be `../../hadoop-hdfs/src/main/proto` and client proto dirs — verify with `ls`).

- [ ] **Step 2: Rewrite version strings in README + merge_pseudo_cluster defaults**

In `tests/merge_pseudo_cluster.rs`, change default home:

```rust
.unwrap_or_else(|| PathBuf::from("/Users/zwshao/hadoop/hadoop-dist/target/hadoop-3.3.1"));
```

Update module docs/comments that say `3.3.6` → `3.3.1`. Leave `APPROVED_TXID_DELTA: u64 = 2` and path-set comparison logic unchanged. Clear or update hard-coded `JAVA_IMAGE` path after Task 6 produces a new baseline (temporary: keep path pattern under `namenode/result/current/fsimage_*` and resolve latest in test if already supported; otherwise update the constant in Task 6).

- [ ] **Step 3: Release build**

```bash
cargo build --release
./target/release/fsimage-merge --help
```

Expected: help lists `--storage`.

- [ ] **Step 4: Commit**

```bash
git add hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs
git commit -m "$(cat <<'EOF'
fix: adapt fsimage-merge-rs for Hadoop 3.3.1

EOF
)"
```

---

### Task 4: Build 3.3.1 dist and configure pseudo-cluster site XMLs

**Files:**
- Produce: `hadoop-dist/target/hadoop-3.3.1/` (build artifact, not committed)
- Create/overwrite after build:  
  `hadoop-dist/target/hadoop-3.3.1/etc/hadoop/core-site.xml`  
  `hadoop-dist/target/hadoop-3.3.1/etc/hadoop/hdfs-site.xml`
- Modify: `run/pseudo-hdfs/stress-editlog.sh` (version + JDK)

**Interfaces:**
- Consumes: compiled Hadoop 3.3.1
- Produces: `HADOOP_HOME` usable for format/start/stress

- [ ] **Step 1: Package distribution (skip tests)**

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 1.8)
export PATH="$JAVA_HOME/bin:$PATH"
cd /Users/zwshao/hadoop
mvn package -Pdist -DskipTests -Dtar -Dmaven.javadoc.skip=true
```

Expected: directory `hadoop-dist/target/hadoop-3.3.1` exists with `bin/hdfs`.

If native/protobuf build fails on macOS, retry with profiles/flags already known to work on this machine for Hadoop 3.x dist without native (document the exact successful command in the commit message / README note). Prefer a working dist over enabling every native codec.

- [ ] **Step 2: Write site configuration pointing at `run/pseudo-hdfs`**

`core-site.xml`:

```xml
<configuration>
  <property>
    <name>fs.defaultFS</name>
    <value>hdfs://localhost:9000</value>
  </property>
</configuration>
```

`hdfs-site.xml` (NameNode dir must be **`namenode`**, not `namenode-result-rs`):

```xml
<configuration>
  <property>
    <name>dfs.replication</name>
    <value>1</value>
  </property>
  <property>
    <name>dfs.namenode.name.dir</name>
    <value>file:///Users/zwshao/hadoop/run/pseudo-hdfs/namenode</value>
  </property>
  <property>
    <name>dfs.datanode.data.dir</name>
    <value>file:///Users/zwshao/hadoop/run/pseudo-hdfs/datanode</value>
  </property>
  <property>
    <name>dfs.namenode.datanode.registration.ip-hostname-check</name>
    <value>false</value>
  </property>
  <property>
    <name>dfs.namenode.checkpoint.period</name>
    <value>2147483647</value>
  </property>
  <property>
    <name>dfs.namenode.checkpoint.txns</name>
    <value>2147483647</value>
  </property>
  <property>
    <name>dfs.namenode.missing.checkpoint.periods.before.shutdown</name>
    <value>2147483647</value>
  </property>
  <property>
    <name>dfs.namenode.num.extra.edits.retained</name>
    <value>2147483647</value>
  </property>
  <property>
    <name>dfs.namenode.max.extra.edits.segments.retained</name>
    <value>2147483647</value>
  </property>
  <property>
    <name>dfs.namenode.num.checkpoints.retained</name>
    <value>2</value>
  </property>
  <property>
    <name>dfs.namenode.edit.log.autoroll.check.interval.ms</name>
    <value>2147483647</value>
  </property>
</configuration>
```

- [ ] **Step 3: Update stress script defaults**

In `run/pseudo-hdfs/stress-editlog.sh`:

```bash
export JAVA_HOME="${JAVA_HOME:-$(/usr/libexec/java_home -v 1.8)}"
export HADOOP_HOME="${HADOOP_HOME:-/Users/zwshao/hadoop/hadoop-dist/target/hadoop-3.3.1}"
```

Keep logic (mkdir/put/rm/rollEdits). Script is under untracked `run/`; no git commit required for data dirs, but if the script is later tracked, include it.

- [ ] **Step 4: Commit only tracked doc/script updates if any**

If `stress-editlog.sh` remains untracked, skip commit. If READMEs already covered in Task 2–3, no extra commit. Optional note commit only when tracked files changed in this task.

---

### Task 5: Delete 3.3.6 data, format 3.3.1, generate edits

**Files:**
- Delete: `run/pseudo-hdfs/namenode/`, `datanode/`, `namenode-result-rs/`, and any `namenode/result/` leftovers
- Create: fresh storage via format + DN start

**Interfaces:**
- Consumes: configured `HADOOP_HOME=.../hadoop-3.3.1`
- Produces: `run/pseudo-hdfs/namenode/current` with `layoutVersion=-66` and multiple `edits_*` segments

- [ ] **Step 1: Stop any running NN/DN (best effort)**

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 1.8)
export HADOOP_HOME=/Users/zwshao/hadoop/hadoop-dist/target/hadoop-3.3.1
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH"
$HADOOP_HOME/sbin/stop-dfs.sh || true
```

- [ ] **Step 2: Delete old cluster data**

```bash
rm -rf /Users/zwshao/hadoop/run/pseudo-hdfs/namenode \
       /Users/zwshao/hadoop/run/pseudo-hdfs/datanode \
       /Users/zwshao/hadoop/run/pseudo-hdfs/namenode-result-rs \
       /Users/zwshao/hadoop/run/pseudo-hdfs/namenode-result
mkdir -p /Users/zwshao/hadoop/run/pseudo-hdfs
```

- [ ] **Step 3: Format NameNode**

```bash
echo Y | hdfs namenode -format
grep layoutVersion /Users/zwshao/hadoop/run/pseudo-hdfs/namenode/current/VERSION
```

Expected: `layoutVersion=-66`.

- [ ] **Step 4: Start DFS and smoke put**

```bash
start-dfs.sh
hdfs dfs -mkdir -p /smoke
echo 'hello-331' > /tmp/hello-331.txt
hdfs dfs -put -f /tmp/hello-331.txt /smoke/
hdfs dfs -ls /smoke
hdfs dfsadmin -rollEdits
```

Expected: file listed; `edits_*` appears under `namenode/current`.

- [ ] **Step 5: Generate merge workload**

Prefer a **smaller** stress than 100×100 for first acceptance (faster), then optionally full:

```bash
ROUNDS=5 FILES_PER_ROUND=20 /Users/zwshao/hadoop/run/pseudo-hdfs/stress-editlog.sh
```

Expected: multiple finalized `edits_*` segments; `seen_txid` advanced.

- [ ] **Step 6: Stop NameNode before merge**

```bash
stop-dfs.sh
# confirm no in_use.lock or document warning if present after stop
ls /Users/zwshao/hadoop/run/pseudo-hdfs/namenode/in_use.lock 2>/dev/null || echo 'no lock'
```

No git commit (runtime data only).

---

### Task 6: Java baseline + Rust merge + content alignment

**Files:**
- Modify: `tests/merge_pseudo_cluster.rs` — set `JAVA_IMAGE` (or discovery) to the new Java baseline fsimage path after Java merge
- Possibly fix Rust opcode/replay gaps revealed by new edits

**Interfaces:**
- Consumes: stopped NN storage at `run/pseudo-hdfs/namenode/current`
- Produces: Java result under `run/pseudo-hdfs/namenode/result/`; Rust under `run/pseudo-hdfs/namenode-result-rs/`; green acceptance test

- [ ] **Step 1: Run Java merge baseline**

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 1.8)
export HADOOP_HOME=/Users/zwshao/hadoop/hadoop-dist/target/hadoop-3.3.1
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
MERGE_JAR=/Users/zwshao/hadoop/hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/target/hadoop-hdfs-fsimage-merge-3.3.1.jar
export HADOOP_CLASSPATH="$MERGE_JAR:${HADOOP_CLASSPATH:-}"
/Users/zwshao/hadoop/hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/bin/hdfs-merge-fsimage \
  --storage /Users/zwshao/hadoop/run/pseudo-hdfs/namenode \
  --output  /Users/zwshao/hadoop/run/pseudo-hdfs/namenode/result \
  --force
ls /Users/zwshao/hadoop/run/pseudo-hdfs/namenode/result/current/fsimage_*
```

Expected: exit 0; at least one `fsimage_*` (not `.md5`).

- [ ] **Step 2: Run Rust merge**

```bash
cd /Users/zwshao/hadoop/hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs
./target/release/fsimage-merge \
  --storage /Users/zwshao/hadoop/run/pseudo-hdfs/namenode/current \
  --output  /Users/zwshao/hadoop/run/pseudo-hdfs/namenode-result-rs \
  --force
```

Expected: exit 0. If unsupported opcode → implement or narrow stress until MVP opcodes only; **do not** silently skip opcodes.

- [ ] **Step 3: Point acceptance test at new Java image and run it**

Update `JAVA_IMAGE` constant (or latest-fsimage discovery) to the Step 1 path. Then:

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 1.8)
export HADOOP_HOME=/Users/zwshao/hadoop/hadoop-dist/target/hadoop-3.3.1
cargo test --test merge_pseudo_cluster -- --nocapture
```

Expected: PASS with path-set equality and `rust_txid + 2 == java_txid` (or whatever the test asserts via `APPROVED_TXID_DELTA`).

- [ ] **Step 4: Optional oiv smoke**

```bash
hdfs oiv -i /Users/zwshao/hadoop/run/pseudo-hdfs/namenode-result-rs/current/fsimage_* \
  -o /tmp/oiv-rs-331.txt -p XML
head /tmp/oiv-rs-331.txt
```

Expected: XML dumps without error.

- [ ] **Step 5: Commit code fixes from acceptance**

```bash
git add hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs
git commit -m "$(cat <<'EOF'
test: accept 3.3.1 pseudo-cluster merge vs Java baseline

EOF
)"
```

Do not commit `run/pseudo-hdfs` binary storage.

---

### Task 7: Docs final pass

**Files:**
- Modify: `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs/README.md`
- Modify: `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/README.txt`
- Modify: `docs/superpowers/specs/2026-07-30-fsimage-merge-3.3.1-port-design.md` — set Status to **Implemented** (or leave Pending → Done)

**Interfaces:**
- Consumes: working commands from Tasks 2–6
- Produces: accurate build/run/accept instructions for 3.3.1

- [ ] **Step 1: Align README commands with reality**

Document:

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 1.8)
export HADOOP_HOME=/Users/zwshao/hadoop/hadoop-dist/target/hadoop-3.3.1
mvn -pl :hadoop-hdfs-fsimage-merge -am package -DskipTests
cd hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs && cargo build --release
```

- [ ] **Step 2: Commit**

```bash
git add hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/README.txt \
  hadoop-hdfs-project/hadoop-hdfs-fsimage-merge-rs/README.md \
  docs/superpowers/specs/2026-07-30-fsimage-merge-3.3.1-port-design.md
git commit -m "$(cat <<'EOF'
docs: finalize 3.3.1 fsimage-merge build and accept notes

EOF
)"
```

---

## Spec coverage (self-review)

| Spec requirement | Task |
|------------------|------|
| Branch from `branch-3.3.1` named `hubspot-3.3.1` | Task 1 |
| Port Java + Rust only (no HubSpot extras) | Task 1 Steps 3–4 |
| pom wire + version 3.3.1 | Task 1 Step 4, Task 2 |
| Rust against 3.3.1 protos / layout -66 | Task 3 |
| Dist + site XML for pseudo cluster | Task 4 |
| Delete 3.3.6 data; re-format | Task 5 |
| Java baseline + Rust content align + txid±2 | Task 6 |
| Docs updated | Task 7 |
| `hubspot-3.3.6` untouched as branch | Task 1 (new branch only) |

## Placeholder scan

No TBD / “implement later” steps; commands and XML contents are concrete. Dist native failure path allows documenting the successful local flag set rather than inventing unavailable toolchains.
