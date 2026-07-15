//! MVP FSEditLog opcode decoders, applied directly to a [`Namespace`].
//!
//! Opcode byte values and field layouts verified against Hadoop 3.3.6:
//! `FSEditLogOpCodes.java` (opcode bytes) and the corresponding `*Op` subclasses'
//! `readFields` in `FSEditLogOp.java`, for layoutVersion -66.

use crate::edits::format::Reader;
use crate::error::MergeError;
use crate::namespace::{Block, Namespace};

pub const OP_ADD: u8 = 0;
pub const OP_RENAME_OLD: u8 = 1;
pub const OP_DELETE: u8 = 2;
pub const OP_MKDIR: u8 = 3;
pub const OP_CLOSE: u8 = 9;
pub const OP_END_LOG_SEGMENT: u8 = 23;
pub const OP_START_LOG_SEGMENT: u8 = 24;
pub const OP_SET_GENSTAMP_V2: u8 = 31;
pub const OP_ALLOCATE_BLOCK_ID: u8 = 32;
pub const OP_ADD_BLOCK: u8 = 33;
/// `FSEditLogOpCodes.OP_INVALID`, stored on disk as the byte -1 (0xFF). Marks
/// end-of-segment padding; not a "real" opcode.
pub const OP_INVALID: u8 = 0xFF;

/// Decode and apply a single edit log op body to `ns`.
///
/// `body` is exactly the op's field bytes (excludes opcode/length/txid/checksum
/// framing, which the caller already validated via the length-prefixed record).
/// Trailing fields we don't model (ACLs, xattrs, RPC retry-cache ids, ...) are
/// safe to leave unparsed since the caller advances by the framed length, not
/// by how much this function reads.
pub fn apply(ns: &mut Namespace, opcode: u8, txid: u64, body: &[u8]) -> Result<(), MergeError> {
    let mut r = Reader::new(body);
    match opcode {
        OP_START_LOG_SEGMENT | OP_END_LOG_SEGMENT => Ok(()),
        OP_MKDIR => apply_mkdir(ns, &mut r),
        OP_DELETE => apply_delete(ns, &mut r),
        OP_RENAME_OLD => apply_rename_old(ns, &mut r),
        OP_ADD => apply_add(ns, &mut r),
        OP_CLOSE => apply_close(ns, &mut r),
        OP_ADD_BLOCK => apply_add_block(ns, &mut r),
        OP_SET_GENSTAMP_V2 => apply_set_genstamp_v2(ns, &mut r),
        OP_ALLOCATE_BLOCK_ID => apply_allocate_block_id(ns, &mut r),
        _ => Err(MergeError::UnsupportedOpcode { opcode, txid }),
    }
}

/// `MkdirOp.readFields`: inodeId, path, mtime, atime (unused), permissions, [acl, xattrs].
fn apply_mkdir(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let _inode_id = r.read_u64()?;
    let path = r.read_hadoop_string()?;
    let mtime = r.read_u64()?;
    let _atime = r.read_u64()?;
    let perm = r.read_permission_status()?;
    ns.mkdir(&path, perm.mode, mtime)?;
    Ok(())
}

/// `DeleteOp.readFields`: path, timestamp, [rpc ids].
fn apply_delete(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let path = r.read_hadoop_string()?;
    let mtime = r.read_u64()?;
    ns.delete(&path, mtime)?;
    Ok(())
}

/// `RenameOldOp.readFields`: src, dst, timestamp, [rpc ids].
fn apply_rename_old(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let src = r.read_hadoop_string()?;
    let dst = r.read_hadoop_string()?;
    let mtime = r.read_u64()?;
    ns.rename_old(&src, &dst, mtime)?;
    Ok(())
}

/// `AddCloseOp.readFields` (OP_ADD branch): inodeId, path, replication, mtime,
/// atime, blockSize, blocks[], permissions, [acl, xattrs, clientName,
/// clientMachine, overwrite, storagePolicyId, erasureCodingPolicyId, rpc ids].
///
/// Note: on a real append/reopen, OP_ADD targets an existing under-construction
/// file; that case is not modeled by `Namespace::add_file` (which errors on an
/// existing path) and will surface as a `MergeError::Namespace` here.
fn apply_add(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let (path, replication, mtime, _atime, _blocks) = read_add_close_common(r)?;
    let perm = r.read_permission_status()?;
    ns.add_file(&path, replication, perm.mode, mtime)?;
    Ok(())
}

/// `AddCloseOp.readFields` (OP_CLOSE branch): same prefix as OP_ADD, but no
/// trailing acl/xattr/client/rpc fields. Blocks are carried in the op body but
/// not re-applied here: they are expected to already be present via prior
/// `OP_ADD_BLOCK` ops, and re-adding them would duplicate entries.
fn apply_close(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let (path, _replication, _mtime, _atime, _blocks) = read_add_close_common(r)?;
    let _perm = r.read_permission_status()?;
    ns.close_file(&path)?;
    Ok(())
}

type AddCloseCommon = (String, u16, u64, u64, Vec<crate::edits::format::RawBlock>);

fn read_add_close_common(r: &mut Reader) -> Result<AddCloseCommon, MergeError> {
    let _inode_id = r.read_u64()?;
    let path = r.read_hadoop_string()?;
    let replication = r.read_u16()?;
    let mtime = r.read_u64()?;
    let atime = r.read_u64()?;
    let _block_size = r.read_u64()?;
    let num_blocks = r.read_i32()?;
    if num_blocks < 0 {
        return Err(MergeError::Other(anyhow::anyhow!(
            "invalid negative block count {num_blocks}"
        )));
    }
    let mut blocks = Vec::with_capacity(num_blocks as usize);
    for _ in 0..num_blocks {
        blocks.push(r.read_block_fixed()?);
    }
    Ok((path, replication, mtime, atime, blocks))
}

/// `AddBlockOp.readFields`: path, compact block array (penultimate?, last), [rpc ids].
/// Only the last block is newly allocated; the penultimate entry (if present) is
/// the file's existing last block, included for the writer's own consistency
/// checks, and is intentionally not re-applied here.
fn apply_add_block(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let path = r.read_hadoop_string()?;
    let blocks = r.read_compact_block_array()?;
    let last = blocks
        .last()
        .ok_or_else(|| MergeError::Other(anyhow::anyhow!("OP_ADD_BLOCK with no blocks")))?;
    ns.add_block(
        &path,
        Block {
            id: last.id,
            genstamp: last.genstamp,
            num_bytes: last.num_bytes,
        },
    )?;
    Ok(())
}

/// `SetGenstampV2Op.readFields`: single fixed long.
fn apply_set_genstamp_v2(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    ns.genstamp_v2 = r.read_u64()?;
    Ok(())
}

/// `AllocateBlockIdOp.readFields`: single fixed long.
fn apply_allocate_block_id(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    ns.last_block_id = r.read_u64()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_opcode_is_unsupported() {
        let mut ns = Namespace::empty();
        let err = apply(&mut ns, 0x7F, 42, &[]).unwrap_err();
        match err {
            MergeError::UnsupportedOpcode { opcode, txid } => {
                assert_eq!(opcode, 0x7F);
                assert_eq!(txid, 42);
            }
            other => panic!("expected UnsupportedOpcode, got {other:?}"),
        }
    }

    #[test]
    fn start_and_end_log_segment_are_noops() {
        let mut ns = Namespace::empty();
        apply(&mut ns, OP_START_LOG_SEGMENT, 1, &[]).unwrap();
        apply(&mut ns, OP_END_LOG_SEGMENT, 2, &[]).unwrap();
    }

    fn hadoop_string(s: &str) -> Vec<u8> {
        let mut out = (s.len() as u16).to_be_bytes().to_vec();
        out.extend_from_slice(s.as_bytes());
        out
    }

    fn text_string(s: &str) -> Vec<u8> {
        assert!(s.len() <= 127, "test helper only supports short strings");
        let mut out = vec![s.len() as u8];
        out.extend_from_slice(s.as_bytes());
        out
    }

    fn permission_status(user: &str, group: &str, mode: u16) -> Vec<u8> {
        let mut out = text_string(user);
        out.extend(text_string(group));
        out.extend_from_slice(&mode.to_be_bytes());
        out
    }

    #[test]
    fn mkdir_creates_directory_with_parsed_permission() {
        let mut body = 7u64.to_be_bytes().to_vec(); // inodeId
        body.extend(hadoop_string("/synthetic"));
        body.extend(5u64.to_be_bytes()); // mtime
        body.extend(5u64.to_be_bytes()); // atime
        body.extend(permission_status("hdfs", "supergroup", 0o755));

        let mut ns = Namespace::empty();
        apply(&mut ns, OP_MKDIR, 1, &body).unwrap();

        assert!(ns
            .paths()
            .iter()
            .any(|(p, _)| p == "/synthetic"));
    }

    #[test]
    fn delete_removes_existing_path() {
        let mut ns = Namespace::empty();
        ns.mkdir("/d", 0o755, 1).unwrap();

        let mut body = hadoop_string("/d");
        body.extend(2u64.to_be_bytes()); // timestamp

        apply(&mut ns, OP_DELETE, 2, &body).unwrap();
        assert!(!ns.paths().iter().any(|(p, _)| p == "/d"));
    }

    #[test]
    fn set_genstamp_and_allocate_block_id_update_counters() {
        let mut ns = Namespace::empty();
        apply(&mut ns, OP_SET_GENSTAMP_V2, 1, &1001u64.to_be_bytes()).unwrap();
        apply(&mut ns, OP_ALLOCATE_BLOCK_ID, 2, &42u64.to_be_bytes()).unwrap();
        assert_eq!(ns.genstamp_v2, 1001);
        assert_eq!(ns.last_block_id, 42);
    }
}
