//! Writing HDFS `fsimage_*` files (uncompressed protobuf format, layout
//! version -66).
//!
//! `NS_INFO`, `INODE`, and `INODE_DIR` are emitted with real data; a
//! minimal `STRING_TABLE` stub is also written so owner/group name lookups
//! succeed on load (see `build_string_table_section`). All other sections
//! (SNAPSHOT*, SECRET_MANAGER, CACHE_MANAGER, ERASURE_CODING,
//! INODE_REFERENCE, FILES_UNDERCONSTRUCTION) are omitted — loaders skip
//! sections absent from `FileSummary.sections`, so omitting them is safe
//! for this MVP.

use std::fs;
use std::path::{Path, PathBuf};

use md5::{Digest, Md5};
use prost::Message;

use crate::error::MergeError;
use crate::namespace::{INode, INodeId, Namespace};

use super::proto::hadoop::hdfs as hdfs_pb;
use super::proto::hadoop::hdfs::fsimage as pb;

const MAGIC: &[u8] = b"HDFSIMG1";
const FILE_VERSION: u32 = 1;

/// NameNode layout version (`-66`), stored as the bit pattern of the signed
/// value reinterpreted as the proto `uint32` field (same on-disk encoding
/// as HDFS `FileSummary.layoutVersion`).
const LAYOUT_VERSION: u32 = (-66i32) as u32;

/// Default block size used when a file's fsimage record doesn't carry one;
/// this crate's `Namespace` model does not track per-file preferred block
/// size, so we fall back to HDFS's historical 128MiB default.
const DEFAULT_PREFERRED_BLOCK_SIZE: u64 = 128 * 1024 * 1024;

/// "No quota" sentinel (`HdfsConstants.QUOTA_RESET == -1`), stored as the
/// bit pattern of `-1i64` reinterpreted as the proto's `uint64` field --
/// matches what Java writes for directories with no explicit quota.
const QUOTA_RESET: u64 = u64::MAX;

/// Save `ns` as an uncompressed protobuf `fsimage_*` file at `path`, plus a
/// sibling `<path>.md5` digest file (format: `<hex> *<basename>\n`, matching
/// Hadoop's `MD5FileUtils`). Emits `NS_INFO`, `INODE`, and `INODE_DIR`
/// sections; see module docs for scope.
pub fn save(path: &Path, ns: &Namespace) -> Result<(), MergeError> {
    let bytes = build_image(ns);
    fs::write(path, &bytes)?;
    write_md5_file(path, &bytes)?;
    Ok(())
}

fn build_image(ns: &Namespace) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(MAGIC);

    let mut summary = pb::FileSummary {
        ondisk_version: FILE_VERSION,
        layout_version: LAYOUT_VERSION,
        codec: None,
        sections: Vec::new(),
    };

    append_section(
        &mut out,
        &mut summary,
        "NS_INFO",
        &build_ns_info(ns).encode_length_delimited_to_vec(),
    );
    append_section(&mut out, &mut summary, "INODE", &build_inode_section(ns));
    append_section(
        &mut out,
        &mut summary,
        "INODE_DIR",
        &build_inode_dir_section(ns),
    );
    append_section(
        &mut out,
        &mut summary,
        "STRING_TABLE",
        &build_string_table_section(),
    );

    let summary_bytes = summary.encode_length_delimited_to_vec();
    out.extend_from_slice(&summary_bytes);
    out.extend_from_slice(&(summary_bytes.len() as u32).to_be_bytes());
    out
}

/// Append a section's already-delimited body bytes to `out`, recording its
/// offset/length in `summary` (mirrors `Saver#commitSection`).
fn append_section(out: &mut Vec<u8>, summary: &mut pb::FileSummary, name: &str, body: &[u8]) {
    let offset = out.len() as u64;
    out.extend_from_slice(body);
    summary.sections.push(pb::file_summary::Section {
        name: Some(name.to_string()),
        length: Some(body.len() as u64),
        offset: Some(offset),
    });
}

fn build_ns_info(ns: &Namespace) -> pb::NameSystemSection {
    pb::NameSystemSection {
        namespace_id: None,
        genstamp_v1: None,
        genstamp_v2: Some(ns.genstamp_v2),
        genstamp_v1_limit: None,
        last_allocated_block_id: Some(ns.last_block_id),
        transaction_id: Some(ns.txid),
        rolling_upgrade_start_time: None,
        last_allocated_striped_block_id: None,
    }
}

fn build_inode_section(ns: &Namespace) -> Vec<u8> {
    let mut buf = Vec::new();
    let header = pb::INodeSection {
        last_inode_id: Some(ns.last_inode_id()),
        num_inodes: Some(ns.inodes.len() as u64),
    };
    buf.extend_from_slice(&header.encode_length_delimited_to_vec());

    for id in sorted_ids(ns) {
        let pb_inode = build_pb_inode(id, &ns.inodes[&INodeId(id)]);
        buf.extend_from_slice(&pb_inode.encode_length_delimited_to_vec());
    }
    buf
}

fn build_inode_dir_section(ns: &Namespace) -> Vec<u8> {
    let mut buf = Vec::new();
    for id in sorted_ids(ns) {
        let INode::Directory { children, .. } = &ns.inodes[&INodeId(id)] else {
            continue;
        };
        if children.is_empty() {
            // Matches Java's `serializeINodeDirectorySection`, which only
            // emits a `DirEntry` for directories that have children.
            continue;
        }
        let entry = pb::i_node_directory_section::DirEntry {
            parent: Some(id),
            children: children.values().map(|c| c.0).collect(),
            ref_children: Vec::new(),
        };
        buf.extend_from_slice(&entry.encode_length_delimited_to_vec());
    }
    buf
}

/// Owner/group name used for every inode (`Namespace` doesn't track real
/// ownership, only the permission mode bits -- see `namespace::INode`).
const STUB_OWNER: &str = "unknown";

/// Minimal `STRING_TABLE` stub so loaders can resolve an
/// owner/group name for every inode instead of crashing on a null lookup
/// (`PBImageTextWriter#append` NPEs on a null field). We write `numEntry=1,
/// maskBits=0`: with `maskBits=0`, `SerialNumberManager.StringTable#get`
/// skips namespacing by serial-number-manager type (see
/// `SerialNumberManager.getMask`), so a single `{id: 0, str: "unknown"}`
/// entry resolves for every owner/group lookup, since every inode we write
/// has owner id = group id = 0 (permission encodes mode only). This is an
/// intentional MVP simplification, not what a real NameNode ever writes
/// (see task report).
fn build_string_table_section() -> Vec<u8> {
    let mut buf = Vec::new();
    let header = pb::StringTableSection {
        num_entry: Some(1),
        mask_bits: Some(0),
    };
    buf.extend_from_slice(&header.encode_length_delimited_to_vec());
    let entry = pb::string_table_section::Entry {
        id: Some(0),
        str: Some(STUB_OWNER.to_string()),
    };
    buf.extend_from_slice(&entry.encode_length_delimited_to_vec());
    buf
}

/// Inode ids in ascending order, for deterministic output byte-for-byte
/// across runs (Java's iteration order over `INodeMap` is insertion-order
/// dependent and not reproduced here; this is an intentional divergence --
/// see task report).
fn sorted_ids(ns: &Namespace) -> Vec<u64> {
    let mut ids: Vec<u64> = ns.inodes.keys().map(|id| id.0).collect();
    ids.sort_unstable();
    ids
}

fn build_pb_inode(id: u64, inode: &INode) -> pb::i_node_section::INode {
    match inode {
        INode::Directory {
            name,
            mtime,
            permission,
            ..
        } => pb::i_node_section::INode {
            r#type: pb::i_node_section::i_node::Type::Directory as i32,
            id,
            name: Some(name.as_bytes().to_vec()),
            file: None,
            directory: Some(pb::i_node_section::INodeDirectory {
                modification_time: Some(*mtime),
                ns_quota: Some(QUOTA_RESET),
                ds_quota: Some(QUOTA_RESET),
                permission: Some(*permission as u64),
                acl: None,
                x_attrs: None,
                type_quotas: None,
            }),
            symlink: None,
        },
        INode::File {
            name,
            blocks,
            mtime,
            atime,
            permission,
            replication,
            under_construction,
        } => {
            let mut file = pb::i_node_section::INodeFile {
                replication: Some(*replication as u32),
                modification_time: Some(*mtime),
                access_time: Some(*atime),
                preferred_block_size: Some(DEFAULT_PREFERRED_BLOCK_SIZE),
                permission: Some(*permission as u64),
                blocks: blocks
                    .iter()
                    .map(|b| hdfs_pb::BlockProto {
                        block_id: b.id,
                        gen_stamp: b.genstamp,
                        num_bytes: Some(b.num_bytes),
                    })
                    .collect(),
                file_uc: None,
                acl: None,
                x_attrs: None,
                storage_policy_id: None,
                block_type: None,
                erasure_coding_policy_id: None,
            };
            if *under_construction {
                // Client identity isn't tracked by `Namespace`; empty
                // strings are a harmless stub (Java only uses these to
                // seed the lease manager, which this MVP doesn't model).
                file.file_uc = Some(pb::i_node_section::FileUnderConstructionFeature {
                    client_name: Some(String::new()),
                    client_machine: Some(String::new()),
                });
            }
            pb::i_node_section::INode {
                r#type: pb::i_node_section::i_node::Type::File as i32,
                id,
                name: Some(name.as_bytes().to_vec()),
                file: Some(file),
                directory: None,
                symlink: None,
            }
        }
        INode::Symlink {
            name,
            target,
            mtime,
            atime,
            permission,
        } => pb::i_node_section::INode {
            r#type: pb::i_node_section::i_node::Type::Symlink as i32,
            id,
            name: Some(name.as_bytes().to_vec()),
            file: None,
            directory: None,
            symlink: Some(pb::i_node_section::INodeSymlink {
                modification_time: Some(*mtime),
                access_time: Some(*atime),
                permission: Some(*permission as u64),
                target: Some(target.as_bytes().to_vec()),
            }),
        },
    }
}

fn write_md5_file(path: &Path, bytes: &[u8]) -> Result<(), MergeError> {
    let digest = Md5::digest(bytes);
    let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    let basename = path.file_name().and_then(|n| n.to_str()).ok_or_else(|| {
        MergeError::Other(anyhow::anyhow!(
            "fsimage path has no file name: {}",
            path.display()
        ))
    })?;
    fs::write(append_extension(path, "md5"), format!("{hex} *{basename}\n"))?;
    Ok(())
}

fn append_extension(path: &Path, ext: &str) -> PathBuf {
    let mut s = path.as_os_str().to_os_string();
    s.push(".");
    s.push(ext);
    PathBuf::from(s)
}
