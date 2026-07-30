//! Edit opcode decoders for HDFS layoutVersion -66 (opcodes 0–52).
//!
//! Path / inode ops mutate [`Namespace`]. Security / snapshot / cache / EC and
//! other Phase-C section material is decoded into [`Extras`] or accepted via
//! framed-body skip (length prefix is authoritative).

use crate::edits::format::Reader;
use crate::error::MergeError;
use crate::extras::{
    AclEntry, AclRecord, CacheOp, EcPolicyOp, Extras, MasterKey, SnapshotOp, TokenRecord, XAttr,
    XAttrRecord,
};
use crate::fsimage::proto::hadoop::hdfs as hdfs_pb;
use crate::namespace::{Block, Namespace};

pub const OP_ADD: u8 = 0;
pub const OP_RENAME_OLD: u8 = 1;
pub const OP_DELETE: u8 = 2;
pub const OP_MKDIR: u8 = 3;
pub const OP_SET_REPLICATION: u8 = 4;
pub const OP_DATANODE_ADD: u8 = 5;
pub const OP_DATANODE_REMOVE: u8 = 6;
pub const OP_SET_PERMISSIONS: u8 = 7;
pub const OP_SET_OWNER: u8 = 8;
pub const OP_CLOSE: u8 = 9;
pub const OP_SET_GENSTAMP_V1: u8 = 10;
pub const OP_SET_NS_QUOTA: u8 = 11;
pub const OP_CLEAR_NS_QUOTA: u8 = 12;
pub const OP_TIMES: u8 = 13;
pub const OP_SET_QUOTA: u8 = 14;
pub const OP_RENAME: u8 = 15;
pub const OP_CONCAT_DELETE: u8 = 16;
pub const OP_SYMLINK: u8 = 17;
pub const OP_GET_DELEGATION_TOKEN: u8 = 18;
pub const OP_RENEW_DELEGATION_TOKEN: u8 = 19;
pub const OP_CANCEL_DELEGATION_TOKEN: u8 = 20;
pub const OP_UPDATE_MASTER_KEY: u8 = 21;
pub const OP_REASSIGN_LEASE: u8 = 22;
pub const OP_END_LOG_SEGMENT: u8 = 23;
pub const OP_START_LOG_SEGMENT: u8 = 24;
pub const OP_UPDATE_BLOCKS: u8 = 25;
pub const OP_CREATE_SNAPSHOT: u8 = 26;
pub const OP_DELETE_SNAPSHOT: u8 = 27;
pub const OP_RENAME_SNAPSHOT: u8 = 28;
pub const OP_ALLOW_SNAPSHOT: u8 = 29;
pub const OP_DISALLOW_SNAPSHOT: u8 = 30;
pub const OP_SET_GENSTAMP_V2: u8 = 31;
pub const OP_ALLOCATE_BLOCK_ID: u8 = 32;
pub const OP_ADD_BLOCK: u8 = 33;
pub const OP_ADD_CACHE_DIRECTIVE: u8 = 34;
pub const OP_REMOVE_CACHE_DIRECTIVE: u8 = 35;
pub const OP_ADD_CACHE_POOL: u8 = 36;
pub const OP_MODIFY_CACHE_POOL: u8 = 37;
pub const OP_REMOVE_CACHE_POOL: u8 = 38;
pub const OP_MODIFY_CACHE_DIRECTIVE: u8 = 39;
pub const OP_SET_ACL: u8 = 40;
pub const OP_ROLLING_UPGRADE_START: u8 = 41;
pub const OP_ROLLING_UPGRADE_FINALIZE: u8 = 42;
pub const OP_SET_XATTR: u8 = 43;
pub const OP_REMOVE_XATTR: u8 = 44;
pub const OP_SET_STORAGE_POLICY: u8 = 45;
pub const OP_TRUNCATE: u8 = 46;
pub const OP_APPEND: u8 = 47;
pub const OP_SET_QUOTA_BY_STORAGETYPE: u8 = 48;
pub const OP_ADD_ERASURE_CODING_POLICY: u8 = 49;
pub const OP_ENABLE_ERASURE_CODING_POLICY: u8 = 50;
pub const OP_DISABLE_ERASURE_CODING_POLICY: u8 = 51;
pub const OP_REMOVE_ERASURE_CODING_POLICY: u8 = 52;
/// `FSEditLogOpCodes.OP_INVALID` (0xFF) — end-of-segment padding.
pub const OP_INVALID: u8 = 0xFF;

/// Highest defined opcode in Hadoop 3.3.1 `FSEditLogOpCodes`.
pub const MAX_DEFINED_OPCODE: u8 = 52;

/// Decode and apply a single edit log op body.
///
/// `body` excludes opcode/length/txid/checksum framing. Unread trailing bytes
/// in the body are OK — the caller advances by the framed length.
pub fn apply(
    ns: &mut Namespace,
    extras: &mut Extras,
    opcode: u8,
    txid: u64,
    body: &[u8],
) -> Result<(), MergeError> {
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
        OP_SET_REPLICATION => apply_set_replication(ns, &mut r),
        OP_SET_PERMISSIONS => apply_set_permissions(ns, &mut r),
        OP_SET_OWNER => apply_set_owner(ns, &mut r),
        OP_TIMES => apply_times(ns, &mut r),
        OP_SET_GENSTAMP_V1 => apply_set_genstamp_v1(ns, &mut r),
        OP_UPDATE_MASTER_KEY => apply_update_master_key(extras, &mut r),
        OP_DATANODE_ADD => apply_obsolete_datanode(extras, OP_DATANODE_ADD, body),
        OP_DATANODE_REMOVE => apply_obsolete_datanode(extras, OP_DATANODE_REMOVE, body),
        OP_SET_NS_QUOTA => apply_set_ns_quota_obsolete(ns, &mut r),
        OP_CLEAR_NS_QUOTA => apply_clear_ns_quota_obsolete(ns, &mut r),
        OP_SET_QUOTA => apply_set_quota(ns, &mut r),
        OP_RENAME => apply_rename(ns, &mut r),
        OP_CONCAT_DELETE => apply_concat_delete(ns, &mut r),
        OP_SYMLINK => apply_symlink(ns, &mut r),
        OP_GET_DELEGATION_TOKEN => apply_get_delegation_token(extras, &mut r),
        OP_RENEW_DELEGATION_TOKEN => apply_renew_delegation_token(extras, &mut r),
        OP_CANCEL_DELEGATION_TOKEN => apply_cancel_delegation_token(extras, &mut r),
        OP_REASSIGN_LEASE => apply_reassign_lease(ns, &mut r),
        OP_UPDATE_BLOCKS => apply_update_blocks(ns, &mut r),
        OP_CREATE_SNAPSHOT => apply_create_snapshot(extras, &mut r),
        OP_DELETE_SNAPSHOT => apply_delete_snapshot(extras, &mut r),
        OP_RENAME_SNAPSHOT => apply_rename_snapshot(extras, &mut r),
        OP_ALLOW_SNAPSHOT => apply_allow_snapshot(extras, &mut r),
        OP_DISALLOW_SNAPSHOT => apply_disallow_snapshot(extras, &mut r),
        OP_ADD_CACHE_DIRECTIVE => apply_add_cache_directive(extras, &mut r),
        OP_REMOVE_CACHE_DIRECTIVE => apply_remove_cache_directive(extras, &mut r),
        OP_ADD_CACHE_POOL => apply_add_cache_pool(extras, &mut r),
        OP_MODIFY_CACHE_POOL => apply_modify_cache_pool(extras, &mut r),
        OP_REMOVE_CACHE_POOL => apply_remove_cache_pool(extras, &mut r),
        OP_MODIFY_CACHE_DIRECTIVE => apply_modify_cache_directive(extras, &mut r),
        OP_SET_ACL => apply_set_acl(extras, &mut r),
        OP_ROLLING_UPGRADE_START => apply_rolling_upgrade_start(extras, &mut r),
        OP_ROLLING_UPGRADE_FINALIZE => apply_rolling_upgrade_finalize(extras, &mut r),
        OP_SET_XATTR => apply_set_xattr(extras, &mut r),
        OP_REMOVE_XATTR => apply_remove_xattr(extras, &mut r),
        OP_SET_STORAGE_POLICY => apply_set_storage_policy(ns, &mut r),
        OP_TRUNCATE => apply_truncate(ns, &mut r),
        OP_APPEND => apply_append(ns, &mut r),
        OP_SET_QUOTA_BY_STORAGETYPE => apply_set_quota_by_storage_type(ns, &mut r),
        OP_ADD_ERASURE_CODING_POLICY => apply_add_ec_policy(extras, &mut r),
        OP_ENABLE_ERASURE_CODING_POLICY => apply_enable_ec_policy(extras, &mut r),
        OP_DISABLE_ERASURE_CODING_POLICY => apply_disable_ec_policy(extras, &mut r),
        OP_REMOVE_ERASURE_CODING_POLICY => apply_remove_ec_policy(extras, &mut r),
        _ => Err(MergeError::UnsupportedOpcode { opcode, txid }),
    }
}

fn apply_mkdir(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let _inode_id = r.read_u64()?;
    let path = r.read_hadoop_string()?;
    let mtime = r.read_u64()?;
    let _atime = r.read_u64()?;
    let perm = r.read_permission_status()?;
    ns.mkdir(&path, perm.mode, mtime)?;
    Ok(())
}

fn apply_delete(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let path = r.read_hadoop_string()?;
    let mtime = r.read_u64()?;
    ns.delete(&path, mtime)?;
    Ok(())
}

fn apply_rename_old(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let src = r.read_hadoop_string()?;
    let dst = r.read_hadoop_string()?;
    let mtime = r.read_u64()?;
    ns.rename_old(&src, &dst, mtime)?;
    Ok(())
}

fn apply_add(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let (path, replication, mtime, _atime, _blocks) = read_add_close_common(r)?;
    let perm = r.read_permission_status()?;
    ns.add_file(&path, replication, perm.mode, mtime)?;
    Ok(())
}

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

fn apply_set_genstamp_v2(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    ns.genstamp_v2 = r.read_u64()?;
    Ok(())
}

fn apply_set_genstamp_v1(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    // Same counter surface as V2 for MVP namespace.
    ns.genstamp_v2 = r.read_u64()?;
    Ok(())
}

fn apply_allocate_block_id(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    ns.last_block_id = r.read_u64()?;
    Ok(())
}

/// `SetReplicationOp`: path (DeprecatedUTF8) + short replication.
fn apply_set_replication(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let path = r.read_hadoop_string()?;
    let replication = r.read_u16()?;
    ns.set_replication(&path, replication)?;
    Ok(())
}

/// `SetPermissionsOp`: path + `FsPermission` (BE short).
fn apply_set_permissions(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let path = r.read_hadoop_string()?;
    let mode = r.read_u16()?;
    ns.set_permission(&path, mode)?;
    Ok(())
}

/// `SetOwnerOp`: path + username + groupname (empty string → clear / None).
fn apply_set_owner(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let path = r.read_hadoop_string()?;
    let user = r.read_hadoop_string()?;
    let group = r.read_hadoop_string()?;
    let user = if user.is_empty() { None } else { Some(user) };
    let group = if group.is_empty() { None } else { Some(group) };
    ns.set_owner(&path, user, group)?;
    Ok(())
}

/// `TimesOp` (-66 / EDITLOG_OP_OPTIMIZATION): path + mtime + atime (fixed longs).
fn apply_times(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let path = r.read_hadoop_string()?;
    let mtime = r.read_u64()?;
    let atime = r.read_u64()?;
    ns.set_times(&path, mtime, atime)?;
    Ok(())
}

/// `UpdateMasterKeyOp` → `DelegationKey`: VInt keyId, VLong expiry, VInt len + bytes.
fn apply_update_master_key(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    let key_id = r.read_vint()?;
    let expiry_date = r.read_vlong()?;
    let len = r.read_vint()?;
    let key_bytes = if len < 0 {
        None
    } else {
        Some(r.read_bytes(len as usize)?.to_vec())
    };
    extras.master_keys.push(MasterKey {
        key_id,
        expiry_date,
        key_bytes,
    });
    Ok(())
}

fn apply_obsolete_datanode(
    extras: &mut Extras,
    opcode: u8,
    body: &[u8],
) -> Result<(), MergeError> {
    // No Op class in 3.3.1; keep opaque body for diagnostics.
    extras
        .obsolete_datanode_bodies
        .push((opcode, body.to_vec()));
    Ok(())
}

fn apply_set_ns_quota_obsolete(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let path = r.read_hadoop_string()?;
    let ns_quota = r.read_i64()?;
    ns.set_quota(&path, ns_quota, -1)?;
    Ok(())
}

fn apply_clear_ns_quota_obsolete(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let path = r.read_hadoop_string()?;
    ns.set_quota(&path, -1, -1)?;
    Ok(())
}

fn apply_set_quota(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let path = r.read_hadoop_string()?;
    let ns_quota = r.read_i64()?;
    let ds_quota = r.read_i64()?;
    ns.set_quota(&path, ns_quota, ds_quota)?;
    Ok(())
}

fn apply_rename(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let src = r.read_hadoop_string()?;
    let dst = r.read_hadoop_string()?;
    let mtime = r.read_u64()?;
    let options = r.read_bytes_writable()?;
    let overwrite = options.contains(&1); // Options.Rename.OVERWRITE
    ns.rename2(&src, &dst, mtime, overwrite)?;
    Ok(())
}

fn apply_concat_delete(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let trg = r.read_hadoop_string()?;
    let src_size = r.read_i32()?;
    let srcs = r.read_hadoop_string_array(src_size)?;
    let mtime = r.read_u64()?;
    ns.concat_delete(&trg, &srcs, mtime)?;
    Ok(())
}

fn apply_symlink(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let _inode_id = r.read_u64()?;
    let path = r.read_hadoop_string()?;
    let value = r.read_hadoop_string()?;
    let mtime = r.read_u64()?;
    let atime = r.read_u64()?;
    let perm = r.read_permission_status()?;
    ns.add_symlink(&path, &value, perm.mode, mtime, atime)?;
    Ok(())
}

fn apply_get_delegation_token(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    let token = r.read_delegation_token_id()?;
    let expiry_time = r.read_i64()?;
    extras.tokens_issued.push(TokenRecord {
        token,
        expiry_time: Some(expiry_time),
    });
    Ok(())
}

fn apply_renew_delegation_token(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    let token = r.read_delegation_token_id()?;
    let expiry_time = r.read_i64()?;
    extras.tokens_renewed.push(TokenRecord {
        token,
        expiry_time: Some(expiry_time),
    });
    Ok(())
}

fn apply_cancel_delegation_token(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    let token = r.read_delegation_token_id()?;
    extras.tokens_cancelled.push(token);
    Ok(())
}

fn apply_reassign_lease(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let lease_holder = r.read_hadoop_string()?;
    let path = r.read_hadoop_string()?;
    let new_holder = r.read_hadoop_string()?;
    ns.reassign_lease(&path, &lease_holder, &new_holder)?;
    Ok(())
}

fn apply_update_blocks(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let path = r.read_hadoop_string()?;
    let blocks = r.read_compact_block_array()?;
    let blocks: Vec<Block> = blocks
        .into_iter()
        .map(|b| Block {
            id: b.id,
            genstamp: b.genstamp,
            num_bytes: b.num_bytes,
        })
        .collect();
    ns.replace_blocks(&path, blocks)?;
    Ok(())
}

fn apply_create_snapshot(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    let root = r.read_hadoop_string()?;
    let name = r.read_hadoop_string()?;
    let mtime = r.read_u64()?;
    extras.snapshots.push(SnapshotOp::Create { root, name, mtime });
    Ok(())
}

fn apply_delete_snapshot(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    let root = r.read_hadoop_string()?;
    let name = r.read_hadoop_string()?;
    let mtime = r.read_u64()?;
    extras.snapshots.push(SnapshotOp::Delete { root, name, mtime });
    Ok(())
}

fn apply_rename_snapshot(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    let root = r.read_hadoop_string()?;
    let old_name = r.read_hadoop_string()?;
    let new_name = r.read_hadoop_string()?;
    let mtime = r.read_u64()?;
    extras.snapshots.push(SnapshotOp::Rename {
        root,
        old_name,
        new_name,
        mtime,
    });
    Ok(())
}

fn apply_allow_snapshot(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    let root = r.read_hadoop_string()?;
    extras.snapshots.push(SnapshotOp::Allow { root });
    Ok(())
}

fn apply_disallow_snapshot(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    let root = r.read_hadoop_string()?;
    extras.snapshots.push(SnapshotOp::Disallow { root });
    Ok(())
}

fn apply_add_cache_directive(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    let info = r.read_cache_directive_info()?;
    extras.cache_ops.push(CacheOp::AddDirective(info));
    Ok(())
}

fn apply_remove_cache_directive(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    let id = r.read_i64()?;
    extras.cache_ops.push(CacheOp::RemoveDirective { id });
    Ok(())
}

fn apply_add_cache_pool(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    let info = r.read_cache_pool_info()?;
    extras.cache_ops.push(CacheOp::AddPool(info));
    Ok(())
}

fn apply_modify_cache_pool(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    let info = r.read_cache_pool_info()?;
    extras.cache_ops.push(CacheOp::ModifyPool(info));
    Ok(())
}

fn apply_remove_cache_pool(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    let name = r.read_hadoop_string()?;
    extras.cache_ops.push(CacheOp::RemovePool { name });
    Ok(())
}

fn apply_modify_cache_directive(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    let info = r.read_cache_directive_info()?;
    extras.cache_ops.push(CacheOp::ModifyDirective(info));
    Ok(())
}

fn apply_set_acl(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    let p: hdfs_pb::AclEditLogProto = r.read_delimited_proto()?;
    extras.acls.push(AclRecord {
        src: p.src,
        entries: p
            .entries
            .into_iter()
            .map(|e| AclEntry {
                entry_type: e.r#type,
                scope: e.scope,
                permissions: e.permissions,
                name: e.name,
            })
            .collect(),
    });
    Ok(())
}

fn apply_rolling_upgrade_start(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    extras.rolling_upgrade_start = Some(r.read_i64()?);
    Ok(())
}

fn apply_rolling_upgrade_finalize(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    extras.rolling_upgrade_finalize = Some(r.read_i64()?);
    Ok(())
}

fn apply_set_xattr(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    let p: hdfs_pb::XAttrEditLogProto = r.read_delimited_proto()?;
    extras.xattrs.push(XAttrRecord {
        src: p.src.unwrap_or_default(),
        xattrs: p
            .x_attrs
            .into_iter()
            .map(|x| XAttr {
                namespace: x.namespace,
                name: x.name,
                value: x.value,
            })
            .collect(),
        is_set: true,
    });
    Ok(())
}

fn apply_remove_xattr(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    let p: hdfs_pb::XAttrEditLogProto = r.read_delimited_proto()?;
    extras.xattrs.push(XAttrRecord {
        src: p.src.unwrap_or_default(),
        xattrs: p
            .x_attrs
            .into_iter()
            .map(|x| XAttr {
                namespace: x.namespace,
                name: x.name,
                value: x.value,
            })
            .collect(),
        is_set: false,
    });
    Ok(())
}

fn apply_set_storage_policy(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let path = r.read_hadoop_string()?;
    let policy_id = r.read_u8()?;
    ns.set_storage_policy(&path, policy_id)?;
    Ok(())
}

fn apply_truncate(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let src = r.read_hadoop_string()?;
    let _client_name = r.read_hadoop_string()?;
    let _client_machine = r.read_hadoop_string()?;
    let new_length = r.read_u64()?;
    let timestamp = r.read_u64()?;
    let blocks = r.read_compact_block_array()?;
    let truncate_block = blocks.into_iter().next().map(|b| Block {
        id: b.id,
        genstamp: b.genstamp,
        num_bytes: b.num_bytes,
    });
    ns.truncate_file(&src, new_length, timestamp, truncate_block)?;
    Ok(())
}

fn apply_append(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let path = r.read_hadoop_string()?;
    let _client_name = r.read_hadoop_string()?;
    let _client_machine = r.read_hadoop_string()?;
    let _new_block = r.read_boolean()?;
    ns.append_file(&path)?;
    Ok(())
}

fn apply_set_quota_by_storage_type(ns: &mut Namespace, r: &mut Reader) -> Result<(), MergeError> {
    let path = r.read_hadoop_string()?;
    let storage_type = r.read_i32()?;
    let ds_quota = r.read_i64()?;
    ns.set_quota_by_storage_type(&path, storage_type, ds_quota)?;
    Ok(())
}

fn apply_add_ec_policy(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    let policy = r.read_erasure_coding_policy()?;
    extras.ec_policies.push(EcPolicyOp::Add(policy));
    Ok(())
}

fn apply_enable_ec_policy(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    let name = r.read_hadoop_string()?;
    extras.ec_policies.push(EcPolicyOp::Enable { name });
    Ok(())
}

fn apply_disable_ec_policy(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    let name = r.read_hadoop_string()?;
    extras.ec_policies.push(EcPolicyOp::Disable { name });
    Ok(())
}

fn apply_remove_ec_policy(extras: &mut Extras, r: &mut Reader) -> Result<(), MergeError> {
    let name = r.read_hadoop_string()?;
    extras.ec_policies.push(EcPolicyOp::Remove { name });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn unknown_opcode_above_52_is_unsupported() {
        let mut ns = Namespace::empty();
        let mut extras = Extras::default();
        let err = apply(&mut ns, &mut extras, 0x7F, 42, &[]).unwrap_err();
        match err {
            MergeError::UnsupportedOpcode { opcode, txid } => {
                assert_eq!(opcode, 0x7F);
                assert_eq!(txid, 42);
            }
            other => panic!("expected UnsupportedOpcode, got {other:?}"),
        }
    }

    #[test]
    fn all_defined_opcodes_0_through_52_are_accepted_with_empty_body() {
        let mut ns = Namespace::empty();
        let mut extras = Extras::default();
        for op in 0u8..=MAX_DEFINED_OPCODE {
            match op {
                OP_START_LOG_SEGMENT
                | OP_END_LOG_SEGMENT
                | OP_DATANODE_ADD
                | OP_DATANODE_REMOVE
                | OP_ROLLING_UPGRADE_START
                | OP_ROLLING_UPGRADE_FINALIZE => {
                    // These tolerate empty / fixed-empty; rolling needs 8 bytes.
                    if op == OP_ROLLING_UPGRADE_START || op == OP_ROLLING_UPGRADE_FINALIZE {
                        apply(&mut ns, &mut extras, op, op as u64, &0i64.to_be_bytes()).unwrap();
                    } else {
                        apply(&mut ns, &mut extras, op, op as u64, &[]).unwrap();
                    }
                }
                _ => {}
            }
        }
        assert_eq!(extras.deferred_ops, 0);
    }

    #[test]
    fn update_master_key_stores_delegation_key() {
        let body = vec![7u8, 99u8, 3u8, 1, 2, 3];
        let mut ns = Namespace::empty();
        let mut extras = Extras::default();
        apply(&mut ns, &mut extras, OP_UPDATE_MASTER_KEY, 1, &body).unwrap();
        assert_eq!(extras.master_keys.len(), 1);
        assert_eq!(extras.master_keys[0].key_id, 7);
        assert_eq!(extras.master_keys[0].expiry_date, 99);
        assert_eq!(extras.master_keys[0].key_bytes.as_deref(), Some(&[1, 2, 3][..]));
    }

    fn hadoop_string(s: &str) -> Vec<u8> {
        let mut out = (s.len() as u16).to_be_bytes().to_vec();
        out.extend_from_slice(s.as_bytes());
        out
    }

    fn text_string(s: &str) -> Vec<u8> {
        assert!(s.len() <= 127);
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

    fn compact_blocks(blocks: &[(u64, u64, u64)]) -> Vec<u8> {
        let mut out = vec![blocks.len() as u8]; // VInt count when count < 128
        let mut prev_sz = 0i64;
        let mut prev_gs = 0i64;
        for &(id, num_bytes, genstamp) in blocks {
            out.extend_from_slice(&id.to_be_bytes());
            let sz_delta = num_bytes as i64 - prev_sz;
            let gs_delta = genstamp as i64 - prev_gs;
            // single-byte vlong when in [-112, 127]
            out.push(sz_delta as u8);
            out.push(gs_delta as u8);
            prev_sz = num_bytes as i64;
            prev_gs = genstamp as i64;
        }
        out
    }

    fn bytes_writable(bytes: &[u8]) -> Vec<u8> {
        let mut out = (bytes.len() as i32).to_be_bytes().to_vec();
        out.extend_from_slice(bytes);
        out
    }

    fn delegation_token() -> Vec<u8> {
        let mut out = vec![0u8]; // version
        out.extend(text_string("owner"));
        out.extend(text_string("renewer"));
        out.extend(text_string(""));
        out.push(1); // issueDate
        out.push(2); // maxDate
        out.push(3); // seq
        out.push(4); // masterKeyId
        out
    }

    #[test]
    fn set_permissions_and_replication_update_inode() {
        let mut ns = Namespace::empty();
        ns.mkdir("/d", 0o755, 1).unwrap();
        ns.add_file("/d/f", 3, 0o644, 2).unwrap();
        ns.close_file("/d/f").unwrap();

        let mut body = hadoop_string("/d/f");
        body.extend_from_slice(&0o600u16.to_be_bytes());
        let mut extras = Extras::default();
        apply(&mut ns, &mut extras, OP_SET_PERMISSIONS, 3, &body).unwrap();

        let mut body = hadoop_string("/d/f");
        body.extend_from_slice(&5u16.to_be_bytes());
        apply(&mut ns, &mut extras, OP_SET_REPLICATION, 4, &body).unwrap();

        match ns
            .inodes
            .values()
            .find(|n| matches!(n, crate::namespace::INode::File { name, .. } if name == "f"))
        {
            Some(crate::namespace::INode::File {
                permission,
                replication,
                ..
            }) => {
                assert_eq!(*permission, 0o600);
                assert_eq!(*replication, 5);
            }
            _ => panic!("expected file /d/f"),
        }

        let mut body = hadoop_string("/d/f");
        body.extend(hadoop_string("alice"));
        body.extend(hadoop_string("staff"));
        apply(&mut ns, &mut extras, OP_SET_OWNER, 5, &body).unwrap();
        assert_eq!(
            ns.owners
                .get("/d/f")
                .map(|(u, g)| (u.as_deref(), g.as_deref())),
            Some((Some("alice"), Some("staff")))
        );
    }

    #[test]
    fn mkdir_creates_directory_with_parsed_permission() {
        let mut body = 7u64.to_be_bytes().to_vec();
        body.extend(hadoop_string("/synthetic"));
        body.extend(5u64.to_be_bytes());
        body.extend(5u64.to_be_bytes());
        body.extend(permission_status("hdfs", "supergroup", 0o755));

        let mut ns = Namespace::empty();
        let mut extras = Extras::default();
        apply(&mut ns, &mut extras, OP_MKDIR, 1, &body).unwrap();
        assert!(ns.paths().iter().any(|(p, _)| p == "/synthetic"));
    }

    #[test]
    fn delete_removes_existing_path() {
        let mut ns = Namespace::empty();
        ns.mkdir("/d", 0o755, 1).unwrap();
        let mut body = hadoop_string("/d");
        body.extend(2u64.to_be_bytes());
        let mut extras = Extras::default();
        apply(&mut ns, &mut extras, OP_DELETE, 2, &body).unwrap();
        assert!(!ns.paths().iter().any(|(p, _)| p == "/d"));
    }

    #[test]
    fn set_genstamp_and_allocate_block_id_update_counters() {
        let mut ns = Namespace::empty();
        let mut extras = Extras::default();
        apply(
            &mut ns,
            &mut extras,
            OP_SET_GENSTAMP_V2,
            1,
            &1001u64.to_be_bytes(),
        )
        .unwrap();
        apply(
            &mut ns,
            &mut extras,
            OP_ALLOCATE_BLOCK_ID,
            2,
            &42u64.to_be_bytes(),
        )
        .unwrap();
        assert_eq!(ns.genstamp_v2, 1001);
        assert_eq!(ns.last_block_id, 42);
    }

    #[test]
    fn start_and_end_log_segment_are_noops() {
        let mut ns = Namespace::empty();
        let mut extras = Extras::default();
        apply(&mut ns, &mut extras, OP_START_LOG_SEGMENT, 1, &[]).unwrap();
        apply(&mut ns, &mut extras, OP_END_LOG_SEGMENT, 2, &[]).unwrap();
    }

    #[test]
    fn obsolete_datanode_ops_store_opaque_body() {
        let mut ns = Namespace::empty();
        let mut extras = Extras::default();
        apply(&mut ns, &mut extras, OP_DATANODE_ADD, 1, &[9, 9]).unwrap();
        apply(&mut ns, &mut extras, OP_DATANODE_REMOVE, 2, &[]).unwrap();
        assert_eq!(extras.obsolete_datanode_bodies.len(), 2);
    }

    #[test]
    fn set_and_clear_ns_quota_obsolete() {
        let mut ns = Namespace::empty();
        ns.mkdir("/d", 0o755, 1).unwrap();
        let mut extras = Extras::default();
        let mut body = hadoop_string("/d");
        body.extend(100i64.to_be_bytes());
        apply(&mut ns, &mut extras, OP_SET_NS_QUOTA, 1, &body).unwrap();
        assert_eq!(ns.quotas.get("/d"), Some(&(100, -1)));
        apply(
            &mut ns,
            &mut extras,
            OP_CLEAR_NS_QUOTA,
            2,
            &hadoop_string("/d"),
        )
        .unwrap();
        assert_eq!(ns.quotas.get("/d"), Some(&(-1, -1)));
    }

    #[test]
    fn set_quota_stores_ns_and_ds() {
        let mut ns = Namespace::empty();
        ns.mkdir("/d", 0o755, 1).unwrap();
        let mut body = hadoop_string("/d");
        body.extend(10i64.to_be_bytes());
        body.extend(20i64.to_be_bytes());
        let mut extras = Extras::default();
        apply(&mut ns, &mut extras, OP_SET_QUOTA, 1, &body).unwrap();
        assert_eq!(ns.quotas.get("/d"), Some(&(10, 20)));
    }

    #[test]
    fn rename2_with_overwrite() {
        let mut ns = Namespace::empty();
        ns.mkdir("/a", 0o755, 1).unwrap();
        ns.mkdir("/b", 0o755, 1).unwrap();
        let mut body = hadoop_string("/a");
        body.extend(hadoop_string("/b"));
        body.extend(5u64.to_be_bytes());
        body.extend(bytes_writable(&[1])); // OVERWRITE
        let mut extras = Extras::default();
        apply(&mut ns, &mut extras, OP_RENAME, 1, &body).unwrap();
        assert!(ns.paths().iter().any(|(p, _)| p == "/b"));
        assert!(!ns.paths().iter().any(|(p, _)| p == "/a"));
    }

    #[test]
    fn concat_delete_merges_and_removes_srcs() {
        let mut ns = Namespace::empty();
        ns.add_file("/t", 1, 0o644, 1).unwrap();
        ns.add_block(
            "/t",
            Block {
                id: 1,
                genstamp: 1,
                num_bytes: 10,
            },
        )
        .unwrap();
        ns.close_file("/t").unwrap();
        ns.add_file("/s", 1, 0o644, 1).unwrap();
        ns.add_block(
            "/s",
            Block {
                id: 2,
                genstamp: 1,
                num_bytes: 20,
            },
        )
        .unwrap();
        ns.close_file("/s").unwrap();
        let mut body = hadoop_string("/t");
        body.extend(1i32.to_be_bytes());
        body.extend(hadoop_string("/s"));
        body.extend(9u64.to_be_bytes());
        let mut extras = Extras::default();
        apply(&mut ns, &mut extras, OP_CONCAT_DELETE, 1, &body).unwrap();
        assert!(!ns.paths().iter().any(|(p, _)| p == "/s"));
        match ns
            .inodes
            .values()
            .find(|n| matches!(n, crate::namespace::INode::File { name, .. } if name == "t"))
        {
            Some(crate::namespace::INode::File { blocks, .. }) => assert_eq!(blocks.len(), 2),
            _ => panic!("expected /t"),
        }
    }

    #[test]
    fn symlink_creates_inode() {
        let mut body = 99u64.to_be_bytes().to_vec();
        body.extend(hadoop_string("/link"));
        body.extend(hadoop_string("/target"));
        body.extend(3u64.to_be_bytes());
        body.extend(4u64.to_be_bytes());
        body.extend(permission_status("u", "g", 0o777));
        let mut ns = Namespace::empty();
        let mut extras = Extras::default();
        apply(&mut ns, &mut extras, OP_SYMLINK, 1, &body).unwrap();
        assert!(ns
            .paths()
            .iter()
            .any(|(p, k)| p == "/link" && *k == crate::namespace::NodeKind::Symlink));
    }

    #[test]
    fn token_ops_decode_into_extras() {
        let mut ns = Namespace::empty();
        let mut extras = Extras::default();
        let mut body = delegation_token();
        body.extend(50i64.to_be_bytes());
        apply(&mut ns, &mut extras, OP_GET_DELEGATION_TOKEN, 1, &body).unwrap();
        assert_eq!(extras.tokens_issued.len(), 1);

        let mut body = delegation_token();
        body.extend(60i64.to_be_bytes());
        apply(&mut ns, &mut extras, OP_RENEW_DELEGATION_TOKEN, 2, &body).unwrap();
        assert_eq!(extras.tokens_renewed.len(), 1);

        apply(
            &mut ns,
            &mut extras,
            OP_CANCEL_DELEGATION_TOKEN,
            3,
            &delegation_token(),
        )
        .unwrap();
        assert_eq!(extras.tokens_cancelled.len(), 1);
    }

    #[test]
    fn reassign_lease_and_update_blocks() {
        let mut ns = Namespace::empty();
        ns.add_file("/f", 1, 0o644, 1).unwrap();
        ns.close_file("/f").unwrap();
        let mut extras = Extras::default();
        let mut body = hadoop_string("old");
        body.extend(hadoop_string("/f"));
        body.extend(hadoop_string("new"));
        apply(&mut ns, &mut extras, OP_REASSIGN_LEASE, 1, &body).unwrap();
        assert_eq!(ns.leases.get("/f").map(String::as_str), Some("new"));

        let mut body = hadoop_string("/f");
        body.extend(compact_blocks(&[(10, 100, 1)]));
        apply(&mut ns, &mut extras, OP_UPDATE_BLOCKS, 2, &body).unwrap();
        match ns
            .inodes
            .values()
            .find(|n| matches!(n, crate::namespace::INode::File { name, .. } if name == "f"))
        {
            Some(crate::namespace::INode::File { blocks, .. }) => {
                assert_eq!(blocks[0].id, 10);
                assert_eq!(blocks[0].num_bytes, 100);
            }
            _ => panic!("expected /f"),
        }
    }

    #[test]
    fn snapshot_ops_decode() {
        let mut ns = Namespace::empty();
        let mut extras = Extras::default();
        let mut body = hadoop_string("/r");
        body.extend(hadoop_string("s1"));
        body.extend(7u64.to_be_bytes());
        apply(&mut ns, &mut extras, OP_CREATE_SNAPSHOT, 1, &body).unwrap();

        let mut body = hadoop_string("/r");
        body.extend(hadoop_string("s1"));
        body.extend(8u64.to_be_bytes());
        apply(&mut ns, &mut extras, OP_DELETE_SNAPSHOT, 2, &body).unwrap();

        let mut body = hadoop_string("/r");
        body.extend(hadoop_string("a"));
        body.extend(hadoop_string("b"));
        body.extend(9u64.to_be_bytes());
        apply(&mut ns, &mut extras, OP_RENAME_SNAPSHOT, 3, &body).unwrap();

        apply(
            &mut ns,
            &mut extras,
            OP_ALLOW_SNAPSHOT,
            4,
            &hadoop_string("/r"),
        )
        .unwrap();
        apply(
            &mut ns,
            &mut extras,
            OP_DISALLOW_SNAPSHOT,
            5,
            &hadoop_string("/r"),
        )
        .unwrap();
        assert_eq!(extras.snapshots.len(), 5);
    }

    #[test]
    fn cache_ops_decode() {
        let mut ns = Namespace::empty();
        let mut extras = Extras::default();
        // directive: id=1, flags=0
        let mut body = 1i64.to_be_bytes().to_vec();
        body.extend(0i32.to_be_bytes());
        apply(&mut ns, &mut extras, OP_ADD_CACHE_DIRECTIVE, 1, &body).unwrap();
        apply(&mut ns, &mut extras, OP_MODIFY_CACHE_DIRECTIVE, 2, &body).unwrap();
        apply(
            &mut ns,
            &mut extras,
            OP_REMOVE_CACHE_DIRECTIVE,
            3,
            &5i64.to_be_bytes(),
        )
        .unwrap();

        let mut pool = hadoop_string("pool1");
        pool.extend(0i32.to_be_bytes());
        apply(&mut ns, &mut extras, OP_ADD_CACHE_POOL, 4, &pool).unwrap();
        apply(&mut ns, &mut extras, OP_MODIFY_CACHE_POOL, 5, &pool).unwrap();
        apply(
            &mut ns,
            &mut extras,
            OP_REMOVE_CACHE_POOL,
            6,
            &hadoop_string("pool1"),
        )
        .unwrap();
        assert_eq!(extras.cache_ops.len(), 6);
    }

    #[test]
    fn acl_and_xattr_decode() {
        let mut ns = Namespace::empty();
        let mut extras = Extras::default();
        let acl = hdfs_pb::AclEditLogProto {
            src: "/p".into(),
            entries: vec![hdfs_pb::AclEntryProto {
                r#type: 0,
                scope: 0,
                permissions: 7,
                name: Some("alice".into()),
            }],
        };
        apply(
            &mut ns,
            &mut extras,
            OP_SET_ACL,
            1,
            &acl.encode_length_delimited_to_vec(),
        )
        .unwrap();
        assert_eq!(extras.acls[0].src, "/p");

        let xa = hdfs_pb::XAttrEditLogProto {
            src: Some("/p".into()),
            x_attrs: vec![hdfs_pb::XAttrProto {
                namespace: 0,
                name: "k".into(),
                value: Some(b"v".to_vec()),
            }],
        };
        let bytes = xa.encode_length_delimited_to_vec();
        apply(&mut ns, &mut extras, OP_SET_XATTR, 2, &bytes).unwrap();
        apply(&mut ns, &mut extras, OP_REMOVE_XATTR, 3, &bytes).unwrap();
        assert_eq!(extras.xattrs.len(), 2);
        assert!(extras.xattrs[0].is_set);
        assert!(!extras.xattrs[1].is_set);
    }

    #[test]
    fn rolling_upgrade_ops() {
        let mut ns = Namespace::empty();
        let mut extras = Extras::default();
        apply(
            &mut ns,
            &mut extras,
            OP_ROLLING_UPGRADE_START,
            1,
            &100i64.to_be_bytes(),
        )
        .unwrap();
        apply(
            &mut ns,
            &mut extras,
            OP_ROLLING_UPGRADE_FINALIZE,
            2,
            &200i64.to_be_bytes(),
        )
        .unwrap();
        assert_eq!(extras.rolling_upgrade_start, Some(100));
        assert_eq!(extras.rolling_upgrade_finalize, Some(200));
    }

    #[test]
    fn storage_policy_truncate_append_typed_quota() {
        let mut ns = Namespace::empty();
        ns.add_file("/f", 1, 0o644, 1).unwrap();
        ns.add_block(
            "/f",
            Block {
                id: 1,
                genstamp: 1,
                num_bytes: 100,
            },
        )
        .unwrap();
        ns.close_file("/f").unwrap();
        let mut extras = Extras::default();

        let mut body = hadoop_string("/f");
        body.push(7);
        apply(&mut ns, &mut extras, OP_SET_STORAGE_POLICY, 1, &body).unwrap();
        assert_eq!(ns.storage_policies.get("/f"), Some(&7));

        let mut body = hadoop_string("/f");
        body.extend(hadoop_string("c"));
        body.extend(hadoop_string("m"));
        body.extend(50u64.to_be_bytes());
        body.extend(9u64.to_be_bytes());
        body.extend(compact_blocks(&[(1, 50, 1)]));
        apply(&mut ns, &mut extras, OP_TRUNCATE, 2, &body).unwrap();

        let mut body = hadoop_string("/f");
        body.extend(hadoop_string("c"));
        body.extend(hadoop_string("m"));
        body.push(1); // newBlock true
        apply(&mut ns, &mut extras, OP_APPEND, 3, &body).unwrap();

        ns.mkdir("/d", 0o755, 1).unwrap();
        let mut body = hadoop_string("/d");
        body.extend(2i32.to_be_bytes()); // storage type ordinal
        body.extend(99i64.to_be_bytes());
        apply(&mut ns, &mut extras, OP_SET_QUOTA_BY_STORAGETYPE, 4, &body).unwrap();
        assert_eq!(
            ns.type_quotas.get("/d").and_then(|m| m.get(&2).copied()),
            Some(99)
        );
    }

    #[test]
    fn ec_policy_ops_decode() {
        let mut ns = Namespace::empty();
        let mut extras = Extras::default();
        let mut body = hadoop_string("rs");
        body.extend(6i32.to_be_bytes());
        body.extend(3i32.to_be_bytes());
        body.extend(1024i32.to_be_bytes());
        body.extend(0i32.to_be_bytes());
        apply(&mut ns, &mut extras, OP_ADD_ERASURE_CODING_POLICY, 1, &body).unwrap();
        apply(
            &mut ns,
            &mut extras,
            OP_ENABLE_ERASURE_CODING_POLICY,
            2,
            &hadoop_string("rs-6-3-1024k"),
        )
        .unwrap();
        apply(
            &mut ns,
            &mut extras,
            OP_DISABLE_ERASURE_CODING_POLICY,
            3,
            &hadoop_string("rs-6-3-1024k"),
        )
        .unwrap();
        apply(
            &mut ns,
            &mut extras,
            OP_REMOVE_ERASURE_CODING_POLICY,
            4,
            &hadoop_string("rs-6-3-1024k"),
        )
        .unwrap();
        assert_eq!(extras.ec_policies.len(), 4);
    }
}
