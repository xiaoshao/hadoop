//! Side state from edit ops that Phase A does not yet persist into fsimage
//! sections (secret manager, snapshots, cache, EC policies, …).

use std::collections::HashMap;

/// Decoded delegation / master key (`OP_UPDATE_MASTER_KEY`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MasterKey {
    pub key_id: i32,
    pub expiry_date: i64,
    pub key_bytes: Option<Vec<u8>>,
}

/// `DelegationTokenIdentifier` wire fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DelegationTokenId {
    pub owner: String,
    pub renewer: String,
    pub real_user: String,
    pub issue_date: i64,
    pub max_date: i64,
    pub sequence_number: i32,
    pub master_key_id: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenRecord {
    pub token: DelegationTokenId,
    pub expiry_time: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SnapshotOp {
    Create {
        root: String,
        name: String,
        mtime: u64,
    },
    Delete {
        root: String,
        name: String,
        mtime: u64,
    },
    Rename {
        root: String,
        old_name: String,
        new_name: String,
        mtime: u64,
    },
    Allow {
        root: String,
    },
    Disallow {
        root: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheDirectiveInfo {
    pub id: Option<i64>,
    pub path: Option<String>,
    pub replication: Option<i16>,
    pub pool: Option<String>,
    pub expiration_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachePoolInfo {
    pub pool_name: String,
    pub owner: Option<String>,
    pub group: Option<String>,
    pub mode: Option<u16>,
    pub limit: Option<i64>,
    pub max_relative_expiry: Option<i64>,
    pub default_replication: Option<i16>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CacheOp {
    AddDirective(CacheDirectiveInfo),
    ModifyDirective(CacheDirectiveInfo),
    RemoveDirective { id: i64 },
    AddPool(CachePoolInfo),
    ModifyPool(CachePoolInfo),
    RemovePool { name: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AclEntry {
    pub entry_type: i32,
    pub scope: i32,
    pub permissions: i32,
    pub name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AclRecord {
    pub src: String,
    pub entries: Vec<AclEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct XAttr {
    pub namespace: i32,
    pub name: String,
    pub value: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct XAttrRecord {
    pub src: String,
    pub xattrs: Vec<XAttr>,
    /// true = set, false = remove
    pub is_set: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErasureCodingPolicy {
    pub codec: String,
    pub data_units: i32,
    pub parity_units: i32,
    pub cell_size: i32,
    pub extra_options: HashMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EcPolicyOp {
    Add(ErasureCodingPolicy),
    Enable { name: String },
    Disable { name: String },
    Remove { name: String },
}

/// Accumulated extras during edit replay.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Extras {
    pub master_keys: Vec<MasterKey>,
    pub tokens_issued: Vec<TokenRecord>,
    pub tokens_renewed: Vec<TokenRecord>,
    pub tokens_cancelled: Vec<DelegationTokenId>,
    pub snapshots: Vec<SnapshotOp>,
    pub cache_ops: Vec<CacheOp>,
    pub acls: Vec<AclRecord>,
    pub xattrs: Vec<XAttrRecord>,
    pub rolling_upgrade_start: Option<i64>,
    pub rolling_upgrade_finalize: Option<i64>,
    pub ec_policies: Vec<EcPolicyOp>,
    /// Obsolete datanode add/remove bodies (opaque), if any.
    pub obsolete_datanode_bodies: Vec<(u8, Vec<u8>)>,
    /// Reserved counter; Phase A no longer length-skips defined opcodes.
    pub deferred_ops: u64,
}
