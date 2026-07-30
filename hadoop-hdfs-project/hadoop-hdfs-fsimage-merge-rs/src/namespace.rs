use std::collections::{BTreeMap, BTreeSet, HashMap};

/// HDFS root inode id (NameNode convention).
pub const ROOT_INODE_ID: u64 = 16385;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct INodeId(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum NodeKind {
    Directory,
    File,
    Symlink,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Block {
    pub id: u64,
    pub genstamp: u64,
    pub num_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum INode {
    Directory {
        name: String,
        children: BTreeMap<String, INodeId>,
        mtime: u64,
        permission: u16,
    },
    File {
        name: String,
        blocks: Vec<Block>,
        mtime: u64,
        atime: u64,
        permission: u16,
        replication: u16,
        under_construction: bool,
    },
    Symlink {
        name: String,
        target: String,
        mtime: u64,
        atime: u64,
        permission: u16,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NamespaceError {
    #[error("path not found: {0}")]
    NotFound(String),
    #[error("path already exists: {0}")]
    AlreadyExists(String),
    #[error("not a directory: {0}")]
    NotDirectory(String),
    #[error("not a file: {0}")]
    NotFile(String),
    #[error("parent not found: {0}")]
    ParentNotFound(String),
}

pub type Result<T> = std::result::Result<T, NamespaceError>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Namespace {
    pub root: INodeId,
    pub inodes: HashMap<INodeId, INode>,
    next_id: u64,
    pub genstamp_v2: u64,
    pub last_block_id: u64,
    pub txid: u64,
    /// path → (user, group); Phase A side table (not yet in fsimage STRING_TABLE).
    pub owners: HashMap<String, (Option<String>, Option<String>)>,
    /// path → (ns_quota, ds_quota); -1 = reset / unset sentinel used by HDFS.
    pub quotas: HashMap<String, (i64, i64)>,
    /// path → storage-type ordinal → ds_quota.
    pub type_quotas: HashMap<String, HashMap<i32, i64>>,
    /// path → storage policy id.
    pub storage_policies: HashMap<String, u8>,
    /// path → current lease holder.
    pub leases: HashMap<String, String>,
}

impl Namespace {
    pub fn empty() -> Self {
        let root = INodeId(ROOT_INODE_ID);
        let mut inodes = HashMap::new();
        inodes.insert(
            root,
            INode::Directory {
                name: String::new(),
                children: BTreeMap::new(),
                mtime: 0,
                permission: 0o755,
            },
        );
        Self {
            root,
            inodes,
            next_id: ROOT_INODE_ID + 1,
            genstamp_v2: 0,
            last_block_id: 0,
            txid: 0,
            owners: HashMap::new(),
            quotas: HashMap::new(),
            type_quotas: HashMap::new(),
            storage_policies: HashMap::new(),
            leases: HashMap::new(),
        }
    }

    /// Build a namespace from parts loaded out of an fsimage (see
    /// `crate::fsimage::load`). `next_id` should be one past the highest
    /// inode id known to the image so that subsequent edit log replay does
    /// not collide with existing ids.
    pub fn from_loaded_parts(
        root: INodeId,
        inodes: HashMap<INodeId, INode>,
        next_id: u64,
        genstamp_v2: u64,
        last_block_id: u64,
        txid: u64,
    ) -> Self {
        Self {
            root,
            inodes,
            next_id,
            genstamp_v2,
            last_block_id,
            txid,
            owners: HashMap::new(),
            quotas: HashMap::new(),
            type_quotas: HashMap::new(),
            storage_policies: HashMap::new(),
            leases: HashMap::new(),
        }
    }

    pub fn mkdir(&mut self, path: &str, permission: u16, mtime: u64) -> Result<()> {
        let (parent_path, name) = split_parent_name(path)?;
        let parent_id = self.resolve_dir(&parent_path)?;
        if self.lookup_child(parent_id, &name)?.is_some() {
            return Err(NamespaceError::AlreadyExists(path.to_string()));
        }
        let id = self.alloc_id();
        self.inodes.insert(
            id,
            INode::Directory {
                name: name.clone(),
                children: BTreeMap::new(),
                mtime,
                permission,
            },
        );
        self.link_child(parent_id, name, id)?;
        Ok(())
    }

    /// Create an under-construction file at `path`.
    pub fn add_file(
        &mut self,
        path: &str,
        replication: u16,
        permission: u16,
        mtime: u64,
    ) -> Result<()> {
        let (parent_path, name) = split_parent_name(path)?;
        let parent_id = self.resolve_dir(&parent_path)?;
        if self.lookup_child(parent_id, &name)?.is_some() {
            return Err(NamespaceError::AlreadyExists(path.to_string()));
        }
        let id = self.alloc_id();
        self.inodes.insert(
            id,
            INode::File {
                name: name.clone(),
                blocks: Vec::new(),
                mtime,
                atime: mtime,
                permission,
                replication,
                under_construction: true,
            },
        );
        self.link_child(parent_id, name, id)?;
        Ok(())
    }

    pub fn add_block(&mut self, path: &str, block: Block) -> Result<()> {
        let id = self.resolve(path)?;
        let inode = self
            .inodes
            .get_mut(&id)
            .ok_or_else(|| NamespaceError::NotFound(path.to_string()))?;
        match inode {
            INode::File { blocks, .. } => {
                blocks.push(block.clone());
                if block.id > self.last_block_id {
                    self.last_block_id = block.id;
                }
                if block.genstamp > self.genstamp_v2 {
                    self.genstamp_v2 = block.genstamp;
                }
                Ok(())
            }
            INode::Directory { .. } | INode::Symlink { .. } => {
                Err(NamespaceError::NotFile(path.to_string()))
            }
        }
    }

    pub fn close_file(&mut self, path: &str) -> Result<()> {
        let id = self.resolve(path)?;
        let inode = self
            .inodes
            .get_mut(&id)
            .ok_or_else(|| NamespaceError::NotFound(path.to_string()))?;
        match inode {
            INode::File {
                under_construction, ..
            } => {
                *under_construction = false;
                Ok(())
            }
            INode::Directory { .. } | INode::Symlink { .. } => {
                Err(NamespaceError::NotFile(path.to_string()))
            }
        }
    }

    pub fn set_replication(&mut self, path: &str, replication: u16) -> Result<()> {
        let id = self.resolve(path)?;
        match self.inodes.get_mut(&id) {
            Some(INode::File { replication: r, .. }) => {
                *r = replication;
                Ok(())
            }
            Some(INode::Directory { .. } | INode::Symlink { .. }) => {
                Err(NamespaceError::NotFile(path.to_string()))
            }
            None => Err(NamespaceError::NotFound(path.to_string())),
        }
    }

    pub fn set_permission(&mut self, path: &str, permission: u16) -> Result<()> {
        let id = self.resolve(path)?;
        match self.inodes.get_mut(&id) {
            Some(
                INode::File { permission: p, .. }
                | INode::Directory { permission: p, .. }
                | INode::Symlink { permission: p, .. },
            ) => {
                *p = permission;
                Ok(())
            }
            None => Err(NamespaceError::NotFound(path.to_string())),
        }
    }

    /// Owner/group stored on the side until Phase B string-table writeback.
    pub fn set_owner(
        &mut self,
        path: &str,
        user: Option<String>,
        group: Option<String>,
    ) -> Result<()> {
        let _id = self.resolve(path)?;
        self.owners.insert(path.to_string(), (user, group));
        Ok(())
    }

    pub fn set_times(&mut self, path: &str, mtime: u64, atime: u64) -> Result<()> {
        let id = self.resolve(path)?;
        match self.inodes.get_mut(&id) {
            Some(INode::File {
                mtime: m,
                atime: a,
                ..
            }) => {
                *m = mtime;
                *a = atime;
                Ok(())
            }
            Some(INode::Directory { mtime: m, .. }) => {
                *m = mtime;
                Ok(())
            }
            Some(INode::Symlink {
                mtime: m,
                atime: a,
                ..
            }) => {
                *m = mtime;
                *a = atime;
                Ok(())
            }
            None => Err(NamespaceError::NotFound(path.to_string())),
        }
    }

    pub fn set_quota(&mut self, path: &str, ns_quota: i64, ds_quota: i64) -> Result<()> {
        let _id = self.resolve(path)?;
        self.quotas.insert(path.to_string(), (ns_quota, ds_quota));
        Ok(())
    }

    pub fn set_quota_by_storage_type(
        &mut self,
        path: &str,
        storage_type: i32,
        ds_quota: i64,
    ) -> Result<()> {
        let _id = self.resolve(path)?;
        self.type_quotas
            .entry(path.to_string())
            .or_default()
            .insert(storage_type, ds_quota);
        Ok(())
    }

    pub fn set_storage_policy(&mut self, path: &str, policy_id: u8) -> Result<()> {
        let _id = self.resolve(path)?;
        self.storage_policies.insert(path.to_string(), policy_id);
        Ok(())
    }

    pub fn reassign_lease(
        &mut self,
        path: &str,
        _old_holder: &str,
        new_holder: &str,
    ) -> Result<()> {
        let id = self.resolve(path)?;
        match self.inodes.get_mut(&id) {
            Some(INode::File {
                under_construction, ..
            }) => {
                *under_construction = true;
                self.leases.insert(path.to_string(), new_holder.to_string());
                Ok(())
            }
            Some(INode::Directory { .. } | INode::Symlink { .. }) => {
                Err(NamespaceError::NotFile(path.to_string()))
            }
            None => Err(NamespaceError::NotFound(path.to_string())),
        }
    }

    pub fn replace_blocks(&mut self, path: &str, blocks: Vec<Block>) -> Result<()> {
        let id = self.resolve(path)?;
        match self.inodes.get_mut(&id) {
            Some(INode::File {
                blocks: b,
                under_construction,
                ..
            }) => {
                *b = blocks;
                *under_construction = true;
                Ok(())
            }
            Some(INode::Directory { .. } | INode::Symlink { .. }) => {
                Err(NamespaceError::NotFile(path.to_string()))
            }
            None => Err(NamespaceError::NotFound(path.to_string())),
        }
    }

    pub fn append_file(&mut self, path: &str) -> Result<()> {
        let id = self.resolve(path)?;
        match self.inodes.get_mut(&id) {
            Some(INode::File {
                under_construction, ..
            }) => {
                *under_construction = true;
                Ok(())
            }
            Some(INode::Directory { .. } | INode::Symlink { .. }) => {
                Err(NamespaceError::NotFile(path.to_string()))
            }
            None => Err(NamespaceError::NotFound(path.to_string())),
        }
    }

    pub fn truncate_file(
        &mut self,
        path: &str,
        new_length: u64,
        mtime: u64,
        truncate_block: Option<Block>,
    ) -> Result<()> {
        let id = self.resolve(path)?;
        match self.inodes.get_mut(&id) {
            Some(INode::File {
                blocks,
                mtime: mt,
                under_construction,
                ..
            }) => {
                *mt = mtime;
                *under_construction = true;
                if let Some(tb) = truncate_block {
                    let mut kept = Vec::new();
                    let mut sum = 0u64;
                    for b in blocks.iter() {
                        if sum + b.num_bytes <= new_length {
                            sum += b.num_bytes;
                            kept.push(b.clone());
                        } else {
                            break;
                        }
                    }
                    if sum < new_length || kept.is_empty() {
                        kept.push(tb);
                    } else if let Some(last) = kept.last_mut() {
                        *last = tb;
                    }
                    *blocks = kept;
                } else {
                    let mut kept = Vec::new();
                    let mut sum = 0u64;
                    for b in blocks.iter() {
                        if sum + b.num_bytes <= new_length {
                            sum += b.num_bytes;
                            kept.push(b.clone());
                        } else {
                            let remain = new_length.saturating_sub(sum);
                            if remain > 0 {
                                let mut last = b.clone();
                                last.num_bytes = remain;
                                kept.push(last);
                            }
                            break;
                        }
                    }
                    *blocks = kept;
                }
                Ok(())
            }
            Some(INode::Directory { .. } | INode::Symlink { .. }) => {
                Err(NamespaceError::NotFile(path.to_string()))
            }
            None => Err(NamespaceError::NotFound(path.to_string())),
        }
    }

    pub fn add_symlink(
        &mut self,
        path: &str,
        target: &str,
        permission: u16,
        mtime: u64,
        atime: u64,
    ) -> Result<()> {
        let (parent_path, name) = split_parent_name(path)?;
        let parent_id = self.resolve_dir(&parent_path)?;
        if self.lookup_child(parent_id, &name)?.is_some() {
            return Err(NamespaceError::AlreadyExists(path.to_string()));
        }
        let id = self.alloc_id();
        self.inodes.insert(
            id,
            INode::Symlink {
                name: name.clone(),
                target: target.to_string(),
                mtime,
                atime,
                permission,
            },
        );
        self.link_child(parent_id, name, id)?;
        Ok(())
    }

    /// Rename2: if `overwrite` and dst exists, delete dst first.
    pub fn rename2(&mut self, src: &str, dst: &str, mtime: u64, overwrite: bool) -> Result<()> {
        if overwrite && self.resolve(dst).is_ok() {
            self.delete(dst, mtime)?;
        }
        self.rename_old(src, dst, mtime)
    }

    /// Concat sources onto target file, then delete sources.
    pub fn concat_delete(&mut self, trg: &str, srcs: &[String], mtime: u64) -> Result<()> {
        let trg_id = self.resolve(trg)?;
        let mut merged = match self.inodes.get(&trg_id) {
            Some(INode::File { blocks, .. }) => blocks.clone(),
            Some(INode::Directory { .. } | INode::Symlink { .. }) => {
                return Err(NamespaceError::NotFile(trg.to_string()));
            }
            None => return Err(NamespaceError::NotFound(trg.to_string())),
        };
        for src in srcs {
            let src_id = self.resolve(src)?;
            match self.inodes.get(&src_id) {
                Some(INode::File { blocks, .. }) => merged.extend(blocks.iter().cloned()),
                Some(INode::Directory { .. } | INode::Symlink { .. }) => {
                    return Err(NamespaceError::NotFile(src.to_string()));
                }
                None => return Err(NamespaceError::NotFound(src.to_string())),
            }
        }
        if let Some(INode::File {
            blocks,
            mtime: mt,
            ..
        }) = self.inodes.get_mut(&trg_id)
        {
            *blocks = merged;
            *mt = mtime;
        }
        for src in srcs {
            self.delete(src, mtime)?;
        }
        Ok(())
    }

    pub fn rename_old(&mut self, src: &str, dst: &str, mtime: u64) -> Result<()> {
        let (src_parent_path, src_name) = split_parent_name(src)?;
        let (dst_parent_path, dst_name) = split_parent_name(dst)?;

        let src_parent_id = self.resolve_dir(&src_parent_path)?;
        let src_id = self
            .lookup_child(src_parent_id, &src_name)?
            .ok_or_else(|| NamespaceError::NotFound(src.to_string()))?;

        let dst_parent_id = self.resolve_dir(&dst_parent_path)?;
        if self.lookup_child(dst_parent_id, &dst_name)?.is_some() {
            return Err(NamespaceError::AlreadyExists(dst.to_string()));
        }

        self.unlink_child(src_parent_id, &src_name)?;

        let inode = self
            .inodes
            .get_mut(&src_id)
            .ok_or_else(|| NamespaceError::NotFound(src.to_string()))?;
        match inode {
            INode::Directory { name, mtime: mt, .. } => {
                *name = dst_name.clone();
                *mt = mtime;
            }
            INode::File {
                name,
                mtime: mt,
                atime,
                ..
            } => {
                *name = dst_name.clone();
                *mt = mtime;
                *atime = mtime;
            }
            INode::Symlink {
                name,
                mtime: mt,
                atime,
                ..
            } => {
                *name = dst_name.clone();
                *mt = mtime;
                *atime = mtime;
            }
        }

        self.link_child(dst_parent_id, dst_name, src_id)?;
        Ok(())
    }

    pub fn delete(&mut self, path: &str, mtime: u64) -> Result<()> {
        if path == "/" || path.is_empty() {
            return Err(NamespaceError::NotFound(path.to_string()));
        }
        let (parent_path, name) = split_parent_name(path)?;
        let parent_id = self.resolve_dir(&parent_path)?;
        let id = self
            .lookup_child(parent_id, &name)?
            .ok_or_else(|| NamespaceError::NotFound(path.to_string()))?;

        self.unlink_child(parent_id, &name)?;
        self.remove_subtree(id, mtime);
        Ok(())
    }

    pub fn paths(&self) -> BTreeSet<(String, NodeKind)> {
        let mut out = BTreeSet::new();
        self.collect_paths(self.root, String::new(), &mut out);
        out
    }

    /// Highest inode id ever allocated (monotonic; not reclaimed on
    /// delete), matching Java's `FSDirectory#getLastInodeId`. Used by
    /// `fsimage::save` for `INodeSection.lastInodeId`.
    pub fn last_inode_id(&self) -> u64 {
        self.next_id.saturating_sub(1).max(ROOT_INODE_ID)
    }

    fn alloc_id(&mut self) -> INodeId {
        let id = INodeId(self.next_id);
        self.next_id += 1;
        id
    }

    fn resolve(&self, path: &str) -> Result<INodeId> {
        let components = path_components(path);
        if components.is_empty() {
            return Ok(self.root);
        }
        let mut current = self.root;
        for component in components {
            current = self
                .lookup_child(current, component)?
                .ok_or_else(|| NamespaceError::NotFound(path.to_string()))?;
        }
        Ok(current)
    }

    fn resolve_dir(&self, path: &str) -> Result<INodeId> {
        let id = self.resolve(path)?;
        match self.inodes.get(&id) {
            Some(INode::Directory { .. }) => Ok(id),
            Some(INode::File { .. } | INode::Symlink { .. }) => {
                Err(NamespaceError::NotDirectory(path.to_string()))
            }
            None => Err(NamespaceError::NotFound(path.to_string())),
        }
    }

    fn lookup_child(&self, parent: INodeId, name: &str) -> Result<Option<INodeId>> {
        match self.inodes.get(&parent) {
            Some(INode::Directory { children, .. }) => Ok(children.get(name).copied()),
            Some(INode::File { .. } | INode::Symlink { .. }) => Err(NamespaceError::NotDirectory(
                format!("inode {}", parent.0),
            )),
            None => Err(NamespaceError::NotFound(format!("inode {}", parent.0))),
        }
    }

    fn link_child(&mut self, parent: INodeId, name: String, child: INodeId) -> Result<()> {
        match self.inodes.get_mut(&parent) {
            Some(INode::Directory { children, .. }) => {
                children.insert(name, child);
                Ok(())
            }
            Some(INode::File { .. } | INode::Symlink { .. }) => Err(NamespaceError::NotDirectory(
                format!("inode {}", parent.0),
            )),
            None => Err(NamespaceError::NotFound(format!("inode {}", parent.0))),
        }
    }

    fn unlink_child(&mut self, parent: INodeId, name: &str) -> Result<()> {
        match self.inodes.get_mut(&parent) {
            Some(INode::Directory { children, .. }) => {
                children.remove(name);
                Ok(())
            }
            Some(INode::File { .. } | INode::Symlink { .. }) => Err(NamespaceError::NotDirectory(
                format!("inode {}", parent.0),
            )),
            None => Err(NamespaceError::NotFound(format!("inode {}", parent.0))),
        }
    }

    fn remove_subtree(&mut self, id: INodeId, mtime: u64) {
        if let Some(INode::Directory { children, .. }) = self.inodes.get(&id).cloned() {
            for child_id in children.values() {
                self.remove_subtree(*child_id, mtime);
            }
        }
        let _ = mtime;
        self.inodes.remove(&id);
    }

    fn collect_paths(&self, id: INodeId, prefix: String, out: &mut BTreeSet<(String, NodeKind)>) {
        let Some(inode) = self.inodes.get(&id) else {
            return;
        };
        match inode {
            INode::Directory { children, .. } => {
                if !prefix.is_empty() {
                    out.insert((prefix.clone(), NodeKind::Directory));
                }
                for (name, child_id) in children {
                    let child_path = if prefix.is_empty() {
                        format!("/{name}")
                    } else {
                        format!("{prefix}/{name}")
                    };
                    self.collect_paths(*child_id, child_path, out);
                }
            }
            INode::File { .. } => {
                out.insert((prefix, NodeKind::File));
            }
            INode::Symlink { .. } => {
                out.insert((prefix, NodeKind::Symlink));
            }
        }
    }
}

fn path_components(path: &str) -> Vec<&str> {
    path.split('/').filter(|s| !s.is_empty()).collect()
}

fn split_parent_name(path: &str) -> Result<(String, String)> {
    let normalized = path.trim();
    if normalized.is_empty() || normalized == "/" {
        return Err(NamespaceError::NotFound(path.to_string()));
    }
    let parts: Vec<&str> = path_components(normalized);
    if parts.is_empty() {
        return Err(NamespaceError::NotFound(path.to_string()));
    }
    let name = parts.last().unwrap().to_string();
    let parent = if parts.len() == 1 {
        "/".to_string()
    } else {
        format!("/{}", parts[..parts.len() - 1].join("/"))
    };
    Ok((parent, name))
}
