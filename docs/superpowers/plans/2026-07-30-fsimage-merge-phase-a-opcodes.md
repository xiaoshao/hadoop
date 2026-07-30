# FsImage Merge Phase A — Full Opcode 0–52 Support

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make Rust `fsimage-merge` accept every HDFS 3.3.1 edit opcode 0–52 (no hard-fail), apply path/inode metadata ops to `Namespace`, and stash security/snapshot/cache/EC ops in `Extras`.

**Architecture:** Length-prefixed edit framing already isolates op bodies. Extend `opcodes::apply` to cover 0–52; add `extras::Extras` passed through replay; apply setReplication/permissions/owner/times (and similar) onto `Namespace`; decode `OP_UPDATE_MASTER_KEY` into Extras.

**Tech Stack:** Existing Rust crate; Java `FSEditLogOp.java` / `FSEditLogOpCodes.java` as read-only layout reference.

**Spec:** `docs/superpowers/specs/2026-07-30-fsimage-merge-full-opcodes-design.md`

## Global Constraints

- Opcodes **0–52** must not return `UnsupportedOpcode`
- Opcode **>52** except `0xFF` → still hard-fail
- layoutVersion **-66**; no JVM
- Phase A does **not** require full SECRET_MANAGER / snapshot / cache / EC fsimage sections
- Framed body length is authoritative; unread trailing bytes in a body are OK

## File Structure

```text
src/extras.rs          # NEW: Extras side state
src/lib.rs             # pub mod extras
src/edits/mod.rs       # pass &mut Extras through replay
src/edits/opcodes.rs   # all 0–52 dispatch + applies
src/namespace.rs       # set_permission / set_owner / set_replication / set_times
src/checkpoint.rs      # create Extras, pass through
README.md              # Phase A coverage note
tests/...              # opcode 21 + permissions tests
```

---

### Task 1: Extras + accept all 0–52 (unblock merge)

**Files:**
- Create: `src/extras.rs`
- Modify: `src/lib.rs`, `src/edits/mod.rs`, `src/edits/opcodes.rs`, `src/checkpoint.rs`

**Interfaces:**
- Produces: `Extras::default()`, `opcodes::apply(ns, extras, opcode, txid, body)`
- `0..=52` → `Ok` (specific arms or catch-all); `>52` except `0xFF` → `UnsupportedOpcode`

- [x] **Step 1:** Add failing test that `apply(..., 21, ...)` succeeds with empty/minimal body skip
- [x] **Step 2:** Implement `Extras` + change `apply` signature; match `0..=52` accept
- [x] **Step 3:** Plumb Extras through `replay_segment` / `replay_all` / `merge_workdir`
- [x] **Step 4:** `cargo test`; commit

---

### Task 2: Apply inode metadata ops (4, 7, 8, 13)

**Files:**
- Modify: `namespace.rs`, `opcodes.rs`

- [x] **Step 1:** Tests for set_replication / set_permissions / set_owner / times
- [x] **Step 2:** Namespace methods + opcode apply reading Java field layouts
- [x] **Step 3:** `cargo test`; commit

---

### Task 3: Decode OP_UPDATE_MASTER_KEY (21) into Extras + README

**Files:**
- Modify: `opcodes.rs`, `extras.rs`, `README.md`

- [x] **Step 1:** Parse DelegationKey fields into `Extras.master_keys`
- [x] **Step 2:** README: 0–52 supported Phase A; Extras not yet written to image sections
- [x] **Step 3:** Live optional test / manual note; commit

---

## Spec coverage

| Spec item | Task |
|-----------|------|
| 0–52 no UnsupportedOpcode | Task 1 |
| Path ops unchanged | Task 1 (keep arms) |
| Metadata apply | Task 2 |
| Opcode 21 decode → Extras | Task 3 |
| README | Task 3 |
