# FsImage Merge Rust — Phase B (Inode Metadata Persistence)

**Date:** 2026-07-30  
**Status:** Draft for review  
**Parent:** `docs/superpowers/specs/2026-07-30-fsimage-merge-full-opcodes-design.md`  
**Order:** Phase B → C → D (do not skip ahead)

## Goal

Persist inode-attached metadata that Phase A already decodes (or can load from
base image) into the written protobuf fsimage, and load it back symmetrically,
so Rust merge is no longer limited to path tree + mode bits.

**Standard B scope (approved):**

| Field | Source today | Phase B target |
|-------|--------------|----------------|
| Owner / group | `Namespace.owners` path side table | Real names in `STRING_TABLE` + packed permission long on inode |
| Directory ns/ds quota | `Namespace.quotas` side table | `INodeDirectory.ns_quota` / `ds_quota` |
| Storage-type quotas | `Namespace.type_quotas` | `INodeDirectory.type_quotas` |
| Storage policy id | `Namespace.storage_policies` | `INodeFile.storage_policy_id` (and dir if present in layout) |
| ACL | `Extras.acls` only | On `INode` → `AclFeatureProto` |
| XAttrs | `Extras.xattrs` only | On `INode` → xattr feature protobuf |
| File EC policy id | Loaded from image or absent | Preserve / emit `INodeFile.erasure_coding_policy_id` |

**Truth model (approved approach 1):** metadata lives **on the inode** (by
inode id), not path-keyed side tables. Rename/move keeps metadata attached.
`Extras` retains only material for Phase C sections (tokens, snapshots, cache
pools/directives, EC *policy registry* ops 49–52, rolling-upgrade flags).

## Non-goals (Phase B)

- Writing/loading standalone sections: `SECRET_MANAGER`, snapshot*,
  `CACHE_MANAGER`, `ERASURE_CODING` policy section (Phase C)
- Byte-identical fsimage vs Java `saveNamespace`
- JournalNode / HA
- Compressed fsimage
- Changing opcode accept set (0–52 already done in Phase A)

## Architecture

```text
edit replay
  → path ops mutate INode fields (incl. acl/xattr/policy/quota/owner)
  → Extras only for C-bound ops
fsimage::save(Namespace)
  → build STRING_TABLE from distinct owner/group strings
  → emit INODE with acl / xattrs / quotas / storage_policy / ec_id
fsimage::load
  → restore the same fields onto INode
```

### Namespace / INode changes

- Add to `File` / `Directory` / `Symlink` as appropriate:
  - `owner: String`, `group: String` (default `"unknown"` / `"supergroup"` or
    match Java defaults used in tests)
  - `acl: Option<Vec<AclEntry>>`
  - `xattrs: Vec<XAttr>` (or `HashMap`)
  - File: `storage_policy_id: Option<u8>`, `ec_policy_id: Option<u8>`
  - Directory: `ns_quota: i64`, `ds_quota: i64` (HDFS `-1` = reset),
    `type_quotas: HashMap<i32, i64>`
- Remove or stop writing path side tables once migration is complete:
  `owners`, `quotas`, `type_quotas`, `storage_policies` (leases may stay
  side/Extras until UC section work).
- Opcode applies:
  - `SET_OWNER`, `SET_QUOTA*`, `SET_STORAGE_POLICY` → inode fields
  - `SET_ACL` / `SET_XATTR` / `REMOVE_XATTR` → inode fields (stop treating as
    Extras-only)
  - EC *file* id: preserve on load/save; no dedicated 3.3.1 edit opcode to set
    per-file EC id in 0–52 — cluster policy registry remains Extras → Phase C

### Writer / reader

- `build_string_table_section`: assign serial ids for every distinct owner and
  group; pack `permission` fixed64 per HDFS `PermissionStatusFormat`
  (user id / group id / mode).
- Emit `acl`, `x_attrs`, quotas, `storage_policy_id`,
  `erasure_coding_policy_id` when present.
- XAttrs on disk use `XAttrCompactProto` (name bits reference
  `STRING_TABLE`); writer must intern xattr names into the string table the
  same way owner/group are interned. Edit-log `XAttrProto` (full strings) is
  only the replay input form.
- Reader: parse those fields into `INode` (today many are ignored).

### Checkpoint

- Continue threading `Extras` for C; `save` takes `Namespace` only for B
  fields (already on inodes after replay).

## Success criteria (approved: both)

1. **Rust roundtrip:** synthetic Namespace (or merge of synthetic edits) →
   `save` → `load` preserves owner/group, quotas, storage policy, ACL, xattrs,
   and file EC id when set. Unit/integration tests in-crate; no JVM required.
2. **Java oiv alignment (hard gate):** on the 3.3.1 pseudo-cluster storage
   (after Java `FsImageMergeTool` baseline and Rust merge):
   - Compare via `hdfs oiv` (or equivalent) for paths that exercise B fields
     present in that dataset
   - Path set + mode bits remain aligned as in port acceptance
   - For paths with ACL/xattr/policy/quota/owner differences vs Java baseline,
     treat as **Phase B failures** to fix (not defer to D), unless the
     difference is solely a missing Phase C **section** (document and exclude
     those paths/fields explicitly in the test)

`txid` may still differ by the approved ±2 edit-segment open/close exception
relative to Java `saveNamespace` behavior.

## Testing plan

| Test | Env |
|------|-----|
| Unit: set_owner/quota/policy/acl/xattr update inode fields | default `cargo test` |
| Unit/integration: write → reload preserves B fields | default |
| Live: `FSIMAGE_MERGE_STORAGE` merge + Rust reload of B fields | optional env |
| Live: Java baseline + Rust merge + `hdfs oiv` field compare | needs `HADOOP_HOME` / JDK 8; gated or scripted under `run/` docs |

## Implementation order

1. Extend `INode` + migrate apply paths off side tables / Extras for B fields
2. STRING_TABLE + packed permission in writer; reader restore owner/group
3. Persist/load ACL + xattr protobuf features
4. Persist/load quotas + storage_policy + ec_policy_id
5. Roundtrip tests green
6. Java oiv comparison script/test; fix gaps until hard gate passes
7. README + commit

## Out of scope reminders

Phase C next: section writeback for secret manager, snapshots, cache, EC
policy registry. Phase D after C: broader boot/acceptance matrix.
