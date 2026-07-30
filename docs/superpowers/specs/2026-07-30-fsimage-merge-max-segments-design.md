# FsImage Merge Java — `--max-segments` Staged Checkpoint (Design)

**Date:** 2026-07-30  
**Status:** Approved for planning  
**Scope:** Java `FsImageMergeTool` only (`hadoop-hdfs-fsimage-merge`)  
**Related:** `docs/superpowers/specs/2026-07-30-fsimage-merge-3.3.1-port-design.md`

## Goal

Add an optional CLI flag **`--max-segments N`** so offline Java merge can checkpoint after replaying at most **N edit segment files**, then repeat until no segments remain after the latest fsimage.

## Non-goals

- Rust `fsimage-merge` parity for this flag (later)
- Quarantine / move edit files off `current/` to fake a partial `loadFromDisk`
- HA JournalNode / shared-edits staged merge
- Compressed fsimage, multi-version binaries
- Changing NameNode online checkpoint behavior

## Decisions (locked)

| Topic | Choice |
|-------|--------|
| Batch unit | Edit **segment files** (finalized `edits_A-B` and trailing `edits_inprogress_*`), not txn count |
| CLI | `--max-segments N` with `N >= 1`; omit ⇒ one pass over all remaining segments |
| Intermediate storage | Must be NameNode-bootable / tool-resumable after every successful round |
| File movement | **Do not** move segments; truncate the stream list to the first N files |
| Edit log mode at `saveNamespace` | **Not open for write** (`isSegmentOpen() == false`) so checkpoint does **not** create a new `edits_inprogress_*` |
| Default path (no flag) | Same “all segments in one logical pass” UX; implementation may use the non-writable save path (cleaner than today’s writable `loadFromDisk` + `saveNamespace` side effect) |

## Why not stock `loadFromDisk`?

On non-HA, `FSImage.initEditLog` opens journals for write. `saveNamespace` then sees `editLogWasOpen` and calls `startLogSegmentAndWriteHeaderTxn(imageTxId + 1)`, creating `edits_inprogress_*`. That conflicts with staged rounds when later finalized segments still start at the same txid.

Stock `loadFromDisk` also selects all streams after the image and loads them with `maxTxnsToRead = Long.MAX_VALUE`, with no segment-count cap.

Therefore staged merge uses a **custom load + non-writable checkpoint** path inside `FsImageMergeTool` (same package, package-private NN APIs as today).

## Per-round algorithm (`--max-segments N`)

```text
loop:
  1. Inspect storage: latest fsimage → baseTxId
  2. List edit segment files with txid range after baseTxId (ascending start txid)
     - Include finalized segments and a trailing in-progress segment if present
  3. If none → done
  4. Take first min(N, remaining) segment files → open EditLogInputStreams
  5. Load fsimage into memory
  6. loadEdits on that batch only (other files stay on disk untouched)
  7. saveNamespace with edit log not segment-open
     → write fsimage_* only; no new edits_inprogress_*
  8. Update seen_txid to this checkpoint txid
     (writable saveNamespace path normally writes imageTxId+1; we must set explicitly)
  9. Close; rely on existing purge after save to drop edits/images fully covered by the new checkpoint
 10. Goto 1
```

Without `--max-segments`: step 4 takes **all** remaining segments (single round).

**Resume:** After any successful round, disk holds the new fsimage plus any not-yet-covered `edits_*`. Re-running the same command continues from the new `baseTxId`.

## CLI

```text
hadoop ... FsImageMergeTool \
  --storage <namenode_storage_root> \
  [--output <dir>] [--force] \
  [--max-segments N]
```

- `N` must be an integer `>= 1`; otherwise exit non-zero and print usage
- `--output` / `--force` unchanged: copy then staged-merge in the copy

## Error handling

| Case | Behavior |
|------|----------|
| Gap at `baseTxId + 1` (or between selected streams) | Fail the round; do not leave a partial new checkpoint for that round |
| Failure mid `loadEdits` / `saveNamespace` | Non-zero exit; prior successful rounds’ checkpoints remain; rerun after fixing data |
| In-progress segment not last in the pending list | Fail (invalid layout) |
| `N` larger than remaining files | Process all remaining; finish |
| Empty/invalid trailing in-progress | Follow existing NN load rules; do not invent new semantics |

## Success criteria

1. No `--max-segments`: merge succeeds on pseudo-cluster storage; namespace content matches a multi-round run with the same implementation (paths + file/dir types).
2. `--max-segments 1` (or small N) on multi-segment input: multiple rounds; final content matches one full pass of the same non-writable implementation.
3. After any intermediate successful round: re-invoking the tool (or NameNode load of that storage) must not fail due to layout / `seen_txid` / in-progress collision; resume completes.
4. Invalid `N` → non-zero exit.
5. After checkpoint rounds, no spurious `edits_inprogress_*` created solely by `saveNamespace` open-for-write behavior.

## Testing (implementation phase)

- Small integration fixture: several finalized segments ± trailing in-progress; assert round count and final inode set
- Smoke on `run/pseudo-hdfs` with `--max-segments 1`

## Risks / mitigation

| Risk | Mitigation |
|------|------------|
| Non-HA APIs assume write journals | Custom init/read path; assert `!editLog.isSegmentOpen()` before `saveNamespace` |
| `seen_txid` stale without writable finally-block | Explicit write after each checkpoint |
| `purgeOldStorage` deletes unapplied segments | Verify purge keeps segments starting after checkpoint txid; add regression test |
| Behavior drift vs old writable one-shot baseline (txid ±2) | Document: new default may be cleaner; content match is the bar, not byte/txid identity with old side-effect path |

## Implementation sketch (for planning)

1. Parse `--max-segments` in `FsImageMergeTool`
2. Factor merge into a loop over segment batches
3. Replace one-shot `FSNamesystem.loadFromDisk` + writable save with: load image → select/truncate streams → `loadEdits` → non-writable `saveNamespace` → update `seen_txid`
4. Keep `--storage` / `--output` / `--force` behavior
5. Update `README.txt` / `--help`
6. Add tests + pseudo-cluster smoke
