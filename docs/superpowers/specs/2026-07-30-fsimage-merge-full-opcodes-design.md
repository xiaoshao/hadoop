# FsImage Merge Rust — Full Opcode Support (Phased toward Java saveNamespace)

**Date:** 2026-07-30  
**Status:** Approved for planning (Phase A)  
**Related:** `docs/superpowers/specs/2026-07-15-fsimage-merge-rust-design.md`,  
`docs/superpowers/specs/2026-07-30-fsimage-merge-3.3.1-port-design.md`

## Goal

Evolve pure-Rust `fsimage-merge` toward behavioral parity with Java
`FsImageMergeTool` / `FSImage.saveNamespace` on Hadoop NameNode
**layoutVersion -66** (Hadoop **3.3.1–3.3.6**), without depending on a JVM at
build or runtime.

Delivery is **phased**. This document locks the roadmap and the **Phase A**
scope approved for immediate implementation.

## Roadmap

| Phase | Intent |
|-------|--------|
| **A** | Every opcode **0–52** decodes; merge no longer hard-fails on defined ops; path-critical + common metadata applied; extras held in side state |
| **B** | ACL / xattr / storage policy / EC policy id on inodes, persisted in fsimage |
| **C** | Standalone sections: `SECRET_MANAGER`, snapshots, cache manager, EC policies |
| **D** | Broaden acceptance vs Java baseline / NameNode boot on richer clusters |

## Global constraints

- Runtime / build: **no Java / JVM** (vendored `proto/` remains)
- Wire target: **layoutVersion -66**, uncompressed protobuf fsimage
- Defined edit opcodes in 3.3.1: **0–52** (+ `OP_INVALID` = `0xFF` padding)
- Opcode **53 does not exist** in 3.3.1; treat `> 52` (except `0xFF`) as hard-fail
- Unknown / undefined opcode → hard fail (unchanged policy for truly illegal codes)

---

## Phase A (approved)

### Success criteria

1. `apply()` accepts opcodes **0–52** without `UnsupportedOpcode`
2. Field consumption is length-safe (no stream desync); obsolete ops (5, 6, 11, 12) skip/decode correctly
3. Path tree ops remain correct: add/mkdir/delete/rename_old/close/add_block/genstamp/block id
4. Newly applied where model allows: setReplication, setPermissions, setOwner, times, setQuota / setQuotaByStorageType, rename (new), symlink, updateBlocks, reassignLease, append-related as far as `Namespace` allows
5. **`OP_UPDATE_MASTER_KEY` (21)** and other token/snapshot/cache/EC/rolling-upgrade ops: **fully decode** into side structures (`Extras`); may not yet write full fsimage sections
6. Existing pseudo-cluster (including opcode 21) merges with exit 0; Rust reader loads output; root/path model still coherent
7. Unit tests for decode of representative new ops (at least 21 + one permissions/owner + one obsolete skip)

### Non-goals (Phase A)

- Byte-identical fsimage vs Java `saveNamespace`
- Persisting complete `SECRET_MANAGER` / snapshot / cache / EC sections (Phase C)
- Full ACL/xattr round-trip in image (Phase B)
- JournalNode / HA semantics

### Architecture (Phase A)

```text
edits segment
    → frame (opcode, length, txid, body, checksum)
    → opcodes::apply(ns, extras, opcode, body)
         ├─ path / inode mutators → Namespace
         └─ token/snapshot/cache/EC/... → Extras (typed or opaque parsed structs)
    → fsimage::save(Namespace)  // Phase A: existing sections + whatever Extras can already emit
```

| Component | Change |
|-----------|--------|
| `edits/opcodes.rs` | Constants 0–52; match arms for all; helpers per `*Op.readFields` |
| `edits/format.rs` | Any missing readers (e.g. arrays, optional RPC ids) as needed |
| `namespace.rs` | Optional owner/group, richer file/dir fields if required by applied ops |
| `extras` (new or submodule) | Hold decoded master keys, tokens, snapshots, cache, EC policies, etc. |
| `checkpoint.rs` | Thread `Extras` through merge; pass into save when writer gains hooks |
| `fsimage/writer.rs` | Minimal changes in A unless a field is already representable |
| README | Document 0–52 coverage + Phase A limits |

### Opcode handling policy (Phase A)

| Class | Examples | Behavior |
|-------|----------|----------|
| Path / inode core | 0–3, 9, 23–24, 31–33 | Decode + apply (existing + fixes) |
| Inode metadata | 4, 7, 8, 10, 13, 14, 45–48 | Decode + apply to `Namespace` when fields exist |
| Namespace shape | 15–17, 22, 25, 47 | Decode + apply (rename/symlink/lease/blocks/append) |
| Security | 18–21 | Decode → `Extras` (incl. **21**) |
| Snapshots | 26–30 | Decode → `Extras` |
| Cache | 34–39 | Decode → `Extras` |
| ACL / xattr | 40, 43–44 | Decode → `Extras` or inode side maps (persist in B) |
| Rolling upgrade | 41–42 | Decode → `Extras` / flags |
| EC policies | 49–52 | Decode → `Extras` |
| Obsolete | 5, 6, 11, 12 | Decode or skip per historical layout; no fail |

Trailing RPC-ids / retry-cache fields: skip remainder of framed body when layout leaves optional tails (same pattern as current ADD path).

### Testing (Phase A)

- Synthetic bodies for new apply paths (permissions, owner, UPDATE_MASTER_KEY)
- `cargo test` default suite green without cluster
- Optional: `FSIMAGE_MERGE_STORAGE` live merge must succeed on storage that previously failed on opcode 21

### Implementation order (Phase A)

1. Add `Extras` + plumb through `apply` / checkpoint
2. Batch-implement decode+dispatch for all 0–52 (security/snapshot/cache/EC → Extras)
3. Apply inode-metadata and rename/symlink/updateBlocks/lease ops to `Namespace`
4. Tests + README; verify live storage with opcode 21

---

## Later phases (summary only)

**B:** Persist ACL/xattr/storagePolicy/EC id on inodes in writer/reader.  
**C:** Emit/load `SECRET_MANAGER`, snapshot, cache, EC policy sections.  
**D:** Expand acceptance vs Java baseline; NameNode boot matrix.

## Out of scope (all phases unless revisited)

- Compressed fsimage
- Reintroducing JVM dependency
- Supporting pre-`-66` layouts as first-class targets
