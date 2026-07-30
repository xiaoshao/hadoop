# Java FsImage Merge `--max-segments` Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add optional `--max-segments N` to Java `FsImageMergeTool` so offline merge checkpoints after at most N edit segment files, using a non-writable `saveNamespace` path that does not create `edits_inprogress_*`.

**Architecture:** Split CLI from merge engine. A batcher lists pending edit segment files after the latest fsimage and takes the first N. Each round loads that fsimage, `loadEdits` on only those streams, calls `saveNamespace` while `editLog.isSegmentOpen() == false`, writes `seen_txid` to the checkpoint txid, closes, and repeats. Do not call `FSNamesystem.loadFromDisk` (it loads all edits then `openEditLogForWrite`).

**Tech Stack:** Hadoop 3.3.1, JDK 8, Maven module `hadoop-hdfs-fsimage-merge`, JUnit 4 for unit tests.

**Spec:** `docs/superpowers/specs/2026-07-30-fsimage-merge-max-segments-design.md`

## Global Constraints

- Batch unit = edit **segment files** (finalized + trailing in-progress), not txn count
- `--max-segments N` with `N >= 1`; omit ⇒ one pass over all remaining segments
- Do **not** move/quarantine edit files
- Before every `saveNamespace`: `!fsImage.getEditLog().isSegmentOpen()`
- Never call `openEditLogForWrite` / `openForWrite` while unapplied segments remain on disk
- After each successful checkpoint: `storage.writeTransactionIdFileToStorage(checkpointTxId)` (not `checkpointTxId + 1`)
- Intermediate storage must be tool-resumable / NameNode-loadable
- Scope: Java tool only; do not change Rust
- JDK 8: `export JAVA_HOME=$(/usr/libexec/java_home -v 1.8)`

## File Structure

```text
hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/
  pom.xml                          # add junit (test)
  README.txt                       # document --max-segments
  bin/hdfs-merge-fsimage           # unchanged (passes args through)
  src/main/java/.../namenode/
    FsImageMergeTool.java          # CLI parse + loop orchestration
    FsImageMergeEngine.java        # one-round non-writable load+save
    EditSegmentBatcher.java        # list/filter/take-N segment files
  src/test/java/.../namenode/
    TestEditSegmentBatcher.java
    TestFsImageMergeMaxSegments.java  # multi-round content vs one-shot
```

---

### Task 1: `EditSegmentBatcher` — list and take N pending segments

**Files:**
- Create: `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/src/main/java/org/apache/hadoop/hdfs/server/namenode/EditSegmentBatcher.java`
- Create: `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/src/test/java/org/apache/hadoop/hdfs/server/namenode/TestEditSegmentBatcher.java`
- Modify: `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/pom.xml` (add `junit` test dependency)

**Interfaces:**
- Consumes: `File currentDir`, `long baseTxId` (latest fsimage checkpoint txid)
- Produces:
  - `static List<FileJournalManager.EditLogFile> listPending(File currentDir, long baseTxId)`
  - `static List<FileJournalManager.EditLogFile> takeBatch(List<FileJournalManager.EditLogFile> pending, int maxSegments)`
  - Pending = segments where `firstTxId > baseTxId` OR segment covers `baseTxId + 1` (same rules as needing edits after image); sort by `EditLogFile.COMPARE_BY_START_TXID`
  - If any in-progress appears before the last pending entry → throw `IOException`

- [ ] **Step 1: Add JUnit test dependency to pom**

In `pom.xml` inside `<dependencies>`:

```xml
    <dependency>
      <groupId>junit</groupId>
      <artifactId>junit</artifactId>
      <scope>test</scope>
    </dependency>
```

- [ ] **Step 2: Write failing tests for batcher**

```java
package org.apache.hadoop.hdfs.server.namenode;

import static org.junit.Assert.*;
import java.io.File;
import java.util.List;
import org.apache.hadoop.hdfs.server.namenode.FileJournalManager.EditLogFile;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class TestEditSegmentBatcher {
  @Rule public TemporaryFolder tmp = new TemporaryFolder();

  private static void touch(File dir, String name) throws Exception {
    assertTrue(new File(dir, name).createNewFile());
  }

  @Test
  public void listPendingSkipsSegmentsFullyAtOrBeforeBase() throws Exception {
    File cur = tmp.newFolder("current");
    touch(cur, "edits_0000000000000000001-0000000000000000010");
    touch(cur, "edits_0000000000000000011-0000000000000000020");
    touch(cur, "edits_0000000000000000021-0000000000000000030");
    List<EditLogFile> pending = EditSegmentBatcher.listPending(cur, 20);
    assertEquals(1, pending.size());
    assertEquals(21L, pending.get(0).getFirstTxId());
  }

  @Test
  public void takeBatchRespectsMaxSegments() throws Exception {
    File cur = tmp.newFolder("current");
    touch(cur, "edits_0000000000000000001-0000000000000000010");
    touch(cur, "edits_0000000000000000011-0000000000000000020");
    touch(cur, "edits_0000000000000000021-0000000000000000030");
    List<EditLogFile> pending = EditSegmentBatcher.listPending(cur, 0);
    List<EditLogFile> batch = EditSegmentBatcher.takeBatch(pending, 2);
    assertEquals(2, batch.size());
    assertEquals(1L, batch.get(0).getFirstTxId());
    assertEquals(11L, batch.get(1).getFirstTxId());
  }

  @Test
  public void inProgressMustBeLast() throws Exception {
    File cur = tmp.newFolder("current");
    touch(cur, "edits_inprogress_0000000000000000011");
    touch(cur, "edits_0000000000000000021-0000000000000000030");
    try {
      EditSegmentBatcher.listPending(cur, 10);
      fail("expected IOException");
    } catch (java.io.IOException expected) {
      // ok
    }
  }
}
```

- [ ] **Step 3: Run tests — expect FAIL (class missing)**

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 1.8)
cd /Users/zwshao/hadoop
mvn -pl :hadoop-hdfs-fsimage-merge -am test -Dtest=TestEditSegmentBatcher
```

Expected: compilation failure `cannot find symbol: class EditSegmentBatcher`

- [ ] **Step 4: Implement `EditSegmentBatcher`**

```java
package org.apache.hadoop.hdfs.server.namenode;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.hadoop.hdfs.server.namenode.FileJournalManager.EditLogFile;

final class EditSegmentBatcher {
  private EditSegmentBatcher() {}

  static List<EditLogFile> listPending(File currentDir, long baseTxId)
      throws IOException {
    List<EditLogFile> all = FileJournalManager.matchEditLogs(currentDir);
    Collections.sort(all, EditLogFile.COMPARE_BY_START_TXID);
    List<EditLogFile> pending = new ArrayList<>();
    for (EditLogFile elf : all) {
      if (elf.getLastTxId() != org.apache.hadoop.hdfs.server.common
              .HdfsServerConstants.INVALID_TXID
          && elf.getLastTxId() <= baseTxId) {
        continue; // fully covered by image
      }
      if (elf.getFirstTxId() > baseTxId
          || (elf.getFirstTxId() <= baseTxId + 1
              && (elf.isInProgress() || elf.getLastTxId() > baseTxId))) {
        pending.add(elf);
      }
    }
    for (int i = 0; i < pending.size(); i++) {
      if (pending.get(i).isInProgress() && i != pending.size() - 1) {
        throw new IOException(
            "in-progress edit segment must be last pending segment: "
                + pending.get(i).getFile());
      }
    }
    // Contiguity from baseTxId+1 is enforced by the engine when opening streams
    return pending;
  }

  static List<EditLogFile> takeBatch(List<EditLogFile> pending, int maxSegments) {
    if (maxSegments < 1) {
      throw new IllegalArgumentException("maxSegments must be >= 1");
    }
    if (pending.size() <= maxSegments) {
      return new ArrayList<>(pending);
    }
    return new ArrayList<>(pending.subList(0, maxSegments));
  }
}
```

Tighten `listPending` filter if tests disagree with `FileJournalManager.matchEditLogs` naming — prefer “needs replay after `baseTxId`” over clever overlap logic. Minimum bar: finalized segments with `firstTxId == baseTxId + 1` chain, skip `lastTxId <= baseTxId`.

- [ ] **Step 5: Re-run tests — expect PASS**

```bash
mvn -pl :hadoop-hdfs-fsimage-merge -am test -Dtest=TestEditSegmentBatcher
```

Expected: `BUILD SUCCESS`, tests green.

- [ ] **Step 6: Commit**

```bash
git add hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/pom.xml \
  hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/src/main/java/org/apache/hadoop/hdfs/server/namenode/EditSegmentBatcher.java \
  hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/src/test/java/org/apache/hadoop/hdfs/server/namenode/TestEditSegmentBatcher.java
git commit -m "$(cat <<'EOF'
feat(fsimage-merge): add EditSegmentBatcher for max-segments batches

EOF
)"
```

---

### Task 2: CLI — parse `--max-segments` and update help/README

**Files:**
- Modify: `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/src/main/java/org/apache/hadoop/hdfs/server/namenode/FsImageMergeTool.java`
- Modify: `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/README.txt`
- Create: `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/src/test/java/org/apache/hadoop/hdfs/server/namenode/TestFsImageMergeCli.java`

**Interfaces:**
- Consumes: CLI args
- Produces: `Integer maxSegments` — `null` means “all remaining in one round”; non-null means `N >= 1`
- Parsing helper (package-visible for tests): `static Integer parseMaxSegments(String raw)` throws `IllegalArgumentException` if not integer `>= 1`

- [ ] **Step 1: Write failing CLI parse test**

```java
package org.apache.hadoop.hdfs.server.namenode;

import static org.junit.Assert.*;
import org.junit.Test;

public class TestFsImageMergeCli {
  @Test
  public void parseMaxSegmentsAcceptsPositiveInt() {
    assertEquals(Integer.valueOf(1000), FsImageMergeTool.parseMaxSegments("1000"));
  }

  @Test(expected = IllegalArgumentException.class)
  public void parseMaxSegmentsRejectsZero() {
    FsImageMergeTool.parseMaxSegments("0");
  }

  @Test(expected = IllegalArgumentException.class)
  public void parseMaxSegmentsRejectsNonInt() {
    FsImageMergeTool.parseMaxSegments("nope");
  }
}
```

- [ ] **Step 2: Run test — expect FAIL**

```bash
mvn -pl :hadoop-hdfs-fsimage-merge -am test -Dtest=TestFsImageMergeCli
```

Expected: `cannot find symbol: method parseMaxSegments`

- [ ] **Step 3: Add parse helper + wire `--max-segments` in `main` (still call old merge path)**

In `FsImageMergeTool`:

```java
  /** @return null if flag absent; otherwise N >= 1 */
  static Integer parseMaxSegments(String raw) {
    final int n;
    try {
      n = Integer.parseInt(raw);
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(
          "--max-segments requires an integer >= 1, got: " + raw);
    }
    if (n < 1) {
      throw new IllegalArgumentException(
          "--max-segments requires an integer >= 1, got: " + raw);
    }
    return n;
  }
```

In the arg loop add:

```java
      } else if ("--max-segments".equals(a) && i + 1 < args.length) {
        try {
          maxSegments = parseMaxSegments(args[++i]);
        } catch (IllegalArgumentException ex) {
          System.err.println(ex.getMessage());
          printUsage(System.err);
          System.exit(1);
        }
```

Declare `Integer maxSegments = null;` with other locals. Update `printUsage` and `README.txt` with:

```text
  --max-segments N   Optional: checkpoint after replaying at most N edit
                     segment files, then repeat until done (N >= 1).
```

Do **not** change merge behavior yet beyond accepting/storing the flag (pass `maxSegments` into a private method signature if needed, but still one-shot loadFromDisk).

- [ ] **Step 4: Run CLI tests — expect PASS**

```bash
mvn -pl :hadoop-hdfs-fsimage-merge -am test -Dtest=TestFsImageMergeCli
```

- [ ] **Step 5: Commit**

```bash
git add hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/src/main/java/org/apache/hadoop/hdfs/server/namenode/FsImageMergeTool.java \
  hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/README.txt \
  hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/src/test/java/org/apache/hadoop/hdfs/server/namenode/TestFsImageMergeCli.java
git commit -m "$(cat <<'EOF'
feat(fsimage-merge): parse --max-segments CLI flag

EOF
)"
```

---

### Task 3: `FsImageMergeEngine` — one non-writable checkpoint round

**Files:**
- Create: `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/src/main/java/org/apache/hadoop/hdfs/server/namenode/FsImageMergeEngine.java`
- Modify: `hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/src/main/java/org/apache/hadoop/hdfs/server/namenode/FsImageMergeTool.java` (delegate merge work to engine; remove `loadFromDisk` + writable save)

**Interfaces:**
- Consumes: `File workDir` (NameNode storage root containing `current/`), `List<EditLogFile> batch` (possibly empty)
- Produces: `long mergeRound(File workDir, List<EditLogFile> batch)` → checkpoint txid after save; if `batch` empty, no-op return current image txid
- Must:
  1. Build `Configuration` with `dfs.namenode.name.dir` = `workDir` URI (same as today’s tool)
  2. `NameNode.initMetrics`, UGI, generic keys — keep existing tool setup
  3. Construct `FSImage` + `FSNamesystem` **without** `FSNamesystem.loadFromDisk`
  4. Recover/load **latest fsimage only** (use package-private `FSImage` / storage inspect + `loadFSImageFile` path; mirror the image-load half of `FSImage.loadFSImage`, **do not** select all edit streams)
  5. `initEditLog(REGULAR)` / journals so edit log exists; **do not** call `openEditLogForWrite`
  6. Open `EditLogInputStream`s for `batch` files (`EditLogFileInputStream` / `FileJournalManager.addStreamsToCollectionFromFiles`)
  7. Validate first stream starts at `imageTxId + 1` (gap → `IOException`)
  8. `fsImage.loadEdits(streams, fsn)`
  9. Assert `!fsImage.getEditLog().isSegmentOpen()` then `fsImage.saveNamespace(fsn)`
  10. `fsImage.getStorage().writeTransactionIdFileToStorage(checkpointTxId)` where `checkpointTxId = fsImage.getCorrectLastAppliedOrWrittenTxId()`
  11. `fsn.close()` in `finally`
  12. Return `checkpointTxId`

**Critical API facts (do not ignore):**

- `FSNamesystem.loadFromDisk` → private `loadFSImage` → `recoverTransitionRead` loads **all** edits, then `openEditLogForWrite` creates `edits_inprogress_*`. **Forbidden** for staged merge.
- `saveNamespace` creates a new in-progress **only if** `editLog.isSegmentOpen()`. `initJournalsForWrite()` leaves `BETWEEN_LOG_SEGMENTS` (`isSegmentOpen()==false`). That is the desired state at save time.
- `purgeOldStorage` after save must retain segments with `firstTxId > checkpointTxId`. Verify manually on first integration run.

- [ ] **Step 1: Implement `FsImageMergeEngine.mergeRound`**

Keep the class package-private in `org.apache.hadoop.hdfs.server.namenode`. Prefer smallest possible copy of image-load logic from `FSImage.loadFSImage` (image half only). If a package-private helper already loads image without edits, use it; otherwise duplicate the minimal inspect + `loadFSImageFile` sequence.

Skeleton:

```java
final class FsImageMergeEngine {
  private static final Logger LOG = LoggerFactory.getLogger(FsImageMergeEngine.class);

  private FsImageMergeEngine() {}

  /**
   * Load latest fsimage under workDir, apply exactly {@code batch} edit segments,
   * saveNamespace without opening an edit segment, write seen_txid = checkpoint txid.
   * @return checkpoint txid
   */
  static long mergeRound(File workDir, List<EditLogFile> batch) throws IOException {
    // conf + FSImage + FSNamesystem construction (see FsImageMergeTool today)
    // load image only
    // init journals, no openForWrite
    // if batch empty: optionally still ok to return image txid without save
    // else loadEdits(batch streams) → assert !isSegmentOpen() → saveNamespace
    // writeTransactionIdFileToStorage(txid) → close → return txid
  }
}
```

Fill body by reading:

- `FsImageMergeTool.java` (conf setup)
- `FSImage.loadFSImage` / `loadFSImageFile` / `initEditLog`
- `FileJournalManager.addStreamsToCollectionFromFiles`

- [ ] **Step 2: Wire tool to engine for the no-flag path (single batch = all pending)**

Replace:

```java
      fsn = FSNamesystem.loadFromDisk(conf);
      fsn.getFSImage().saveNamespace(fsn);
```

with orchestration:

```java
    File current = new File(workDir, "current");
    // Determine baseTxId from latest fsimage file name under current
    // pending = EditSegmentBatcher.listPending(current, baseTxId)
    // batch = maxSegments == null ? pending : EditSegmentBatcher.takeBatch(pending, maxSegments)
    // Only one round in this task if maxSegments == null; for non-null still one round is OK temporarily
    long txid = FsImageMergeEngine.mergeRound(workDir, batch);
```

For this task, when `maxSegments != null`, still only process **one** batch (loop comes in Task 4). Document with a log line.

Finding `baseTxId` before the engine runs: either parse latest `fsimage_(\d+)` in `current/`, or have `mergeRound` accept `null` batch meaning “discover and apply all” — prefer tool lists pending using batcher so the loop owns batching.

Bootstrap problem: to list pending you need `baseTxId`. Implement:

```java
  static long latestImageTxId(File currentDir) throws IOException
```

in `EditSegmentBatcher` or engine: scan `fsimage_(\\d+)` / `fsimage_rollback_(\\d+)`, take max (same idea as NN inspector). Add a small unit test with touch files.

- [ ] **Step 3: Compile module**

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 1.8)
mvn -pl :hadoop-hdfs-fsimage-merge -am package -DskipTests
```

Expected: `BUILD SUCCESS`

- [ ] **Step 4: Manual smoke (one-shot, no flag) against a copy of pseudo storage**

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 1.8)
export HADOOP_HOME=/Users/zwshao/hadoop/hadoop-dist/target/hadoop-3.3.1
export HADOOP_CLASSPATH=/Users/zwshao/hadoop/hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/target/hadoop-hdfs-fsimage-merge-3.3.1.jar
rm -rf /tmp/nn-merge-smoke && cp -a /Users/zwshao/hadoop/run/pseudo-hdfs/namenode /tmp/nn-merge-smoke
"$HADOOP_HOME/bin/hadoop" org.apache.hadoop.hdfs.server.namenode.FsImageMergeTool \
  --storage /tmp/nn-merge-smoke
ls /tmp/nn-merge-smoke/current/fsimage_* 
ls /tmp/nn-merge-smoke/current/edits_inprogress_* 2>/dev/null || echo "no inprogress (good)"
```

Expected: exit 0; new fsimage present; **no** new `edits_inprogress_*` created by save (pre-existing trailing in-progress may still exist until purged if fully applied).

- [ ] **Step 5: Commit**

```bash
git add hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/src/main/java/org/apache/hadoop/hdfs/server/namenode/FsImageMergeEngine.java \
  hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/src/main/java/org/apache/hadoop/hdfs/server/namenode/FsImageMergeTool.java \
  hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/src/main/java/org/apache/hadoop/hdfs/server/namenode/EditSegmentBatcher.java
git commit -m "$(cat <<'EOF'
feat(fsimage-merge): non-writable single-round merge engine

Replace loadFromDisk/openForWrite path so saveNamespace does not
create edits_inprogress side effects.
EOF
)"
```

---

### Task 4: Loop until pending segments are exhausted

**Files:**
- Modify: `FsImageMergeTool.java` — loop when pending non-empty
- Create: `TestFsImageMergeMaxSegments.java` (integration-style with MiniDFSCluster **or** fixture dirs)

**Interfaces:**
- Consumes: `Integer maxSegments` (`null` ⇒ `takeBatch(pending, pending.size())` i.e. all)
- Produces: multi-round merge; log each round’s batch size and checkpoint txid

- [ ] **Step 1: Implement loop in tool**

```java
    int round = 0;
    while (true) {
      long baseTxId = EditSegmentBatcher.latestImageTxId(current);
      List<EditLogFile> pending = EditSegmentBatcher.listPending(current, baseTxId);
      if (pending.isEmpty()) {
        LOG.info("No pending edit segments after txid {}; done after {} round(s)",
            baseTxId, round);
        break;
      }
      int limit = (maxSegments == null) ? pending.size() : maxSegments;
      List<EditLogFile> batch = EditSegmentBatcher.takeBatch(pending, limit);
      round++;
      LOG.info("Merge round {}: applying {} of {} pending segment(s) after txid {}",
          round, batch.size(), pending.size(), baseTxId);
      FsImageMergeEngine.mergeRound(workDir, batch);
    }
```

Ensure `current` is `new File(workDir, "current")` after `--output` copy.

- [ ] **Step 2: Write integration test — multi-segment vs one-shot content**

Prefer **MiniDFSCluster** if adding test dependency is acceptable:

```xml
    <dependency>
      <groupId>org.apache.hadoop</groupId>
      <artifactId>hadoop-minicluster</artifactId>
      <scope>test</scope>
    </dependency>
```

Test outline:

1. Start MiniDFSCluster, create several directories/files, call `rollEdits` multiple times so `current/` has **≥ 3** finalized edit segments (and stop NN / cluster).
2. Copy name dir to `oneShot/` and `batched/`.
3. Run engine/tool on `oneShot` with `maxSegments == null`.
4. Run tool on `batched` with `maxSegments == 1`.
5. Assert: same set of paths via `FSNamesystem` reload or `OfflineImageViewer` / directory listing of inodes; assert batched required `round >= 2`; assert no `edits_inprogress_*` created solely by checkpoint on either result (allow only if cluster left one unapplied — after full merge, in-progress should be gone or empty per purge rules).

If MiniDFSCluster is too heavy for this module’s classpath, substitute: checked-in minimal `src/test/resources/nn-fixture/` built once from pseudo-cluster (document how to refresh), and run tool against temp copies.

- [ ] **Step 3: Run tests**

```bash
mvn -pl :hadoop-hdfs-fsimage-merge -am test
```

Expected: all module tests PASS.

- [ ] **Step 4: Pseudo-cluster smoke with `--max-segments 1`**

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 1.8)
export HADOOP_HOME=/Users/zwshao/hadoop/hadoop-dist/target/hadoop-3.3.1
export HADOOP_CLASSPATH=.../hadoop-hdfs-fsimage-merge-3.3.1.jar
rm -rf /tmp/nn-merge-batched && cp -a /Users/zwshao/hadoop/run/pseudo-hdfs/namenode /tmp/nn-merge-batched
# Ensure NameNode is stopped first
"$HADOOP_HOME/bin/hadoop" org.apache.hadoop.hdfs.server.namenode.FsImageMergeTool \
  --storage /tmp/nn-merge-batched --max-segments 1
```

Expected: multiple log lines `Merge round N`; exit 0; resumable if killed mid-way (optional manual check: kill after round 1, re-run, completes).

- [ ] **Step 5: Commit**

```bash
git add hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/
git commit -m "$(cat <<'EOF'
feat(fsimage-merge): loop merge rounds for --max-segments

EOF
)"
```

---

### Task 5: Docs + acceptance checklist

**Files:**
- Modify: `README.txt` (examples for `--max-segments`)
- Modify: `docs/superpowers/specs/2026-07-30-fsimage-merge-max-segments-design.md` — set **Status:** Implemented

- [ ] **Step 1: README example**

```text
  # Checkpoint every edit segment file (slow but resumable)
  hdfs-merge-fsimage --storage /path/to/nn --output /path/to/out --max-segments 1

  # Checkpoint every 1000 segment files
  hdfs-merge-fsimage --storage /path/to/nn --max-segments 1000
```

- [ ] **Step 2: Tick success criteria from the spec manually**

| Criterion | Evidence |
|-----------|----------|
| No flag works | smoke log / test |
| `--max-segments 1` matches one-shot content | `TestFsImageMergeMaxSegments` |
| Intermediate resumable | manual or test |
| Invalid N exits non-zero | `TestFsImageMergeCli` |
| No spurious inprogress from save | smoke `ls` |

- [ ] **Step 3: Commit**

```bash
git add hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/README.txt \
  docs/superpowers/specs/2026-07-30-fsimage-merge-max-segments-design.md
git commit -m "$(cat <<'EOF'
docs(fsimage-merge): mark max-segments design implemented

EOF
)"
```

---

## Self-review (plan vs spec)

| Spec requirement | Task |
|------------------|------|
| `--max-segments N`, omit = all | Task 2 + 4 |
| Batch by segment files | Task 1 |
| No file moves | Task 3–4 (stream truncate only) |
| Non-writable save / no new inprogress | Task 3 |
| Explicit `seen_txid` | Task 3 step 10 |
| Bootable / resumable rounds | Task 4 loop + smoke |
| Gap / in-progress-not-last errors | Task 1 + 3 |
| Tests + pseudo smoke | Task 1, 4, 5 |
| Java only | All tasks |

No intentional TBDs. Engine image-load details must be filled from NN sources during Task 3 (cannot paste full `FSImage.loadFSImage` here without drifting); the forbidden APIs and success asserts are explicit.
