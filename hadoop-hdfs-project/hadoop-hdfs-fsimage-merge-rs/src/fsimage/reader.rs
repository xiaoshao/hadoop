use std::collections::HashMap;
use std::fs;
use std::path::Path;

use prost::Message;

use crate::error::MergeError;
use crate::namespace::{Block, INode, INodeId, Namespace, ROOT_INODE_ID};

use super::proto::hadoop::hdfs::fsimage as pb;

const MAGIC: &[u8] = b"HDFSIMG1";
const FILE_VERSION: u32 = 1;

/// Load a `Namespace` from an uncompressed protobuf `fsimage_*` file.
///
/// Only the `NS_INFO`, `INODE`, and `INODE_DIR` sections are interpreted
/// (see module docs); everything else (ACLs, xattrs, snapshots, string
/// table, cache/secret manager, erasure coding policies, symlinks) is
/// ignored for this MVP loader.
pub fn load(path: &Path) -> Result<Namespace, MergeError> {
    let buf = fs::read(path)?;
    check_magic(&buf, path)?;

    let summary = read_summary(&buf, path)?;
    if summary.ondisk_version != FILE_VERSION {
        return Err(MergeError::Other(anyhow::anyhow!(
            "unsupported fsimage ondiskVersion {} in {}",
            summary.ondisk_version,
            path.display()
        )));
    }
    if let Some(codec) = summary.codec.as_ref() {
        if !codec.is_empty() {
            return Err(MergeError::CompressedImage(codec.clone()));
        }
    }

    let mut ns_info: Option<pb::NameSystemSection> = None;
    let mut raw_inodes: HashMap<u64, RawINode> = HashMap::new();
    let mut last_inode_id: u64 = 0;
    let mut dir_entries: Vec<(u64, Vec<u64>)> = Vec::new();

    for section in &summary.sections {
        let name = section.name.as_deref().unwrap_or("");
        let section_buf = slice_section(&buf, section, path)?;
        match name {
            "NS_INFO" => {
                let mut pos = 0usize;
                ns_info = read_delimited::<pb::NameSystemSection>(section_buf, &mut pos)?;
            }
            "INODE" => {
                let mut pos = 0usize;
                let header = read_delimited::<pb::INodeSection>(section_buf, &mut pos)?
                    .ok_or_else(|| {
                        MergeError::Other(anyhow::anyhow!(
                            "missing INodeSection header in {}",
                            path.display()
                        ))
                    })?;
                last_inode_id = header.last_inode_id.unwrap_or(0);
                while let Some(inode) =
                    read_delimited::<pb::i_node_section::INode>(section_buf, &mut pos)?
                {
                    if let Some(raw) = parse_inode(&inode) {
                        raw_inodes.insert(raw.id, raw);
                    }
                }
            }
            "INODE_DIR" => {
                let mut pos = 0usize;
                while let Some(entry) =
                    read_delimited::<pb::i_node_directory_section::DirEntry>(section_buf, &mut pos)?
                {
                    let parent = entry.parent.unwrap_or(0);
                    dir_entries.push((parent, entry.children));
                    // refChildren (snapshot reference nodes) are out of
                    // scope for this MVP loader.
                }
            }
            _ => {
                // NS_INFO/INODE/INODE_DIR are all we need to reconstruct
                // the live tree; other sections (STRING_TABLE,
                // FILES_UNDERCONSTRUCTION, SNAPSHOT*, SECRET_MANAGER,
                // CACHE_MANAGER, ERASURE_CODING, INODE_REFERENCE) are
                // intentionally skipped for now.
            }
        }
    }

    let inodes = build_inodes(raw_inodes, &dir_entries, path)?;

    let ns_info = ns_info.unwrap_or_default();
    let next_id = last_inode_id.saturating_add(1).max(ROOT_INODE_ID + 1);
    let ns = Namespace::from_loaded_parts(
        INodeId(ROOT_INODE_ID),
        inodes,
        next_id,
        ns_info.genstamp_v2.unwrap_or(0),
        ns_info.last_allocated_block_id.unwrap_or(0),
        ns_info.transaction_id.unwrap_or(0),
    );
    Ok(ns)
}

fn check_magic(buf: &[u8], path: &Path) -> Result<(), MergeError> {
    if buf.len() < MAGIC.len() + 4 || &buf[..MAGIC.len()] != MAGIC {
        return Err(MergeError::Other(anyhow::anyhow!(
            "not an fsimage (bad magic, expected {:?}) in {}",
            std::str::from_utf8(MAGIC).unwrap(),
            path.display()
        )));
    }
    Ok(())
}

/// Read the trailing `<FileSummary> summaryLength` footer described in
/// `fsimage.proto`: the last 4 bytes are a big-endian `u32` giving the
/// length of the delimited `FileSummary` message that immediately
/// precedes them.
fn read_summary(buf: &[u8], path: &Path) -> Result<pb::FileSummary, MergeError> {
    let footer_start = buf.len() - 4;
    let summary_length =
        u32::from_be_bytes(buf[footer_start..].try_into().unwrap()) as usize;
    let summary_start = footer_start.checked_sub(summary_length).ok_or_else(|| {
        MergeError::Other(anyhow::anyhow!(
            "fsimage FileSummary length {summary_length} exceeds file size in {}",
            path.display()
        ))
    })?;
    let summary_bytes = &buf[summary_start..footer_start];
    let mut pos = 0usize;
    read_delimited::<pb::FileSummary>(summary_bytes, &mut pos)?.ok_or_else(|| {
        MergeError::Other(anyhow::anyhow!(
            "missing FileSummary in {}",
            path.display()
        ))
    })
}

fn slice_section<'a>(
    buf: &'a [u8],
    section: &pb::file_summary::Section,
    path: &Path,
) -> Result<&'a [u8], MergeError> {
    let offset = section.offset.unwrap_or(0) as usize;
    let length = section.length.unwrap_or(0) as usize;
    let end = offset.checked_add(length).filter(|&e| e <= buf.len());
    match end {
        Some(end) => Ok(&buf[offset..end]),
        None => Err(MergeError::Other(anyhow::anyhow!(
            "fsimage section {:?} (offset={offset}, length={length}) out of bounds in {}",
            section.name,
            path.display()
        ))),
    }
}

/// Read one length-delimited protobuf message (varint length prefix +
/// message bytes), matching Java's `Message#parseDelimitedFrom`. Returns
/// `Ok(None)` at end-of-buffer, matching the `while (parseDelimitedFrom(in))
/// != null` loop idiom used throughout `FSImageFormatProtobuf`.
fn read_delimited<M: Message + Default>(
    buf: &[u8],
    pos: &mut usize,
) -> Result<Option<M>, MergeError> {
    if *pos >= buf.len() {
        return Ok(None);
    }
    let len = read_varint(buf, pos)? as usize;
    let end = pos.checked_add(len).filter(|&e| e <= buf.len()).ok_or_else(|| {
        MergeError::Other(anyhow::anyhow!(
            "delimited protobuf message length {len} exceeds remaining bytes"
        ))
    })?;
    let msg = M::decode(&buf[*pos..end])
        .map_err(|e| MergeError::Other(anyhow::anyhow!("failed to decode protobuf message: {e}")))?;
    *pos = end;
    Ok(Some(msg))
}

fn read_varint(buf: &[u8], pos: &mut usize) -> Result<u64, MergeError> {
    let mut result: u64 = 0;
    let mut shift: u32 = 0;
    loop {
        let byte = *buf.get(*pos).ok_or_else(|| {
            MergeError::Other(anyhow::anyhow!("truncated varint while parsing fsimage"))
        })?;
        *pos += 1;
        result |= ((byte & 0x7f) as u64) << shift;
        if byte & 0x80 == 0 {
            return Ok(result);
        }
        shift += 7;
        if shift >= 64 {
            return Err(MergeError::Other(anyhow::anyhow!(
                "varint too long while parsing fsimage"
            )));
        }
    }
}

struct RawINode {
    id: u64,
    name: String,
    kind: RawKind,
}

enum RawKind {
    File {
        blocks: Vec<Block>,
        mtime: u64,
        atime: u64,
        permission: u16,
        replication: u16,
        under_construction: bool,
    },
    Directory {
        mtime: u64,
        permission: u16,
    },
    Symlink {
        target: String,
        mtime: u64,
        atime: u64,
        permission: u16,
    },
}

/// Decode the mode bits out of the packed permission long. Per
/// `fsimage.proto` / `PermissionStatusFormat`: bits `[0:16)` (LSB) are the
/// mode, `[16:40)` the group's string-table id, `[40:64)` the user's
/// string-table id. We only need the mode for the MVP `Namespace` model.
fn permission_mode(permission: u64) -> u16 {
    (permission & 0xFFFF) as u16
}

fn parse_inode(inode: &pb::i_node_section::INode) -> Option<RawINode> {
    let name = String::from_utf8_lossy(inode.name.as_deref().unwrap_or(&[])).into_owned();
    let kind = match pb::i_node_section::i_node::Type::try_from(inode.r#type) {
        Ok(pb::i_node_section::i_node::Type::File) => {
            let f = inode.file.as_ref()?;
            RawKind::File {
                blocks: f
                    .blocks
                    .iter()
                    .map(|b| Block {
                        id: b.block_id,
                        genstamp: b.gen_stamp,
                        num_bytes: b.num_bytes.unwrap_or(0),
                    })
                    .collect(),
                mtime: f.modification_time.unwrap_or(0),
                atime: f.access_time.unwrap_or(0),
                permission: permission_mode(f.permission.unwrap_or(0)),
                replication: f.replication.unwrap_or(0) as u16,
                under_construction: f.file_uc.is_some(),
            }
        }
        Ok(pb::i_node_section::i_node::Type::Directory) => {
            let d = inode.directory.as_ref()?;
            RawKind::Directory {
                mtime: d.modification_time.unwrap_or(0),
                permission: permission_mode(d.permission.unwrap_or(0)),
            }
        }
        Ok(pb::i_node_section::i_node::Type::Symlink) => {
            let s = inode.symlink.as_ref()?;
            RawKind::Symlink {
                target: String::from_utf8_lossy(s.target.as_deref().unwrap_or(&[])).into_owned(),
                mtime: s.modification_time.unwrap_or(0),
                atime: s.access_time.unwrap_or(0),
                permission: permission_mode(s.permission.unwrap_or(0)),
            }
        }
        Err(_) => return None,
    };
    Some(RawINode {
        id: inode.id,
        name,
        kind,
    })
}

fn build_inodes(
    raw: HashMap<u64, RawINode>,
    dir_entries: &[(u64, Vec<u64>)],
    path: &Path,
) -> Result<HashMap<INodeId, INode>, MergeError> {
    if !raw.contains_key(&ROOT_INODE_ID) {
        return Err(MergeError::Other(anyhow::anyhow!(
            "fsimage {} has no root inode (id={ROOT_INODE_ID})",
            path.display()
        )));
    }

    let mut children_by_parent: HashMap<u64, Vec<u64>> = HashMap::new();
    for (parent, children) in dir_entries {
        children_by_parent
            .entry(*parent)
            .or_default()
            .extend(children.iter().copied());
    }

    let mut inodes: HashMap<INodeId, INode> = HashMap::with_capacity(raw.len());
    for (id, r) in &raw {
        let node = match &r.kind {
            RawKind::Directory { mtime, permission } => {
                let mut children = std::collections::BTreeMap::new();
                if let Some(child_ids) = children_by_parent.get(id) {
                    for child_id in child_ids {
                        if let Some(child) = raw.get(child_id) {
                            children.insert(child.name.clone(), INodeId(*child_id));
                        }
                        // A missing child (e.g. a snapshot reference node,
                        // or a symlink we chose not to model) is skipped.
                    }
                }
                INode::Directory {
                    name: r.name.clone(),
                    children,
                    mtime: *mtime,
                    permission: *permission,
                }
            }
            RawKind::File {
                blocks,
                mtime,
                atime,
                permission,
                replication,
                under_construction,
            } => INode::File {
                name: r.name.clone(),
                blocks: blocks.clone(),
                mtime: *mtime,
                atime: *atime,
                permission: *permission,
                replication: *replication,
                under_construction: *under_construction,
            },
            RawKind::Symlink {
                target,
                mtime,
                atime,
                permission,
            } => INode::Symlink {
                name: r.name.clone(),
                target: target.clone(),
                mtime: *mtime,
                atime: *atime,
                permission: *permission,
            },
        };
        inodes.insert(INodeId(*id), node);
    }
    Ok(inodes)
}
