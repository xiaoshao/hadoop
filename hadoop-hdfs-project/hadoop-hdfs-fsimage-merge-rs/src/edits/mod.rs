//! Edit log binary framing and replay for HDFS layoutVersion -66.
//!
//! Segment file layout, verified against
//! `org.apache.hadoop.hdfs.server.namenode.EditLogFileInputStream#init` and
//! `FSEditLogOp.Writer#writeOp` / `FSEditLogOp.Reader.LengthPrefixedReader`:
//!
//! ```text
//! i32   layoutVersion         (e.g. -66)
//! i32   layout flags length   (always 0 for this layout version)
//! repeated {
//!   u8    opcode              (0xFF / OP_INVALID marks end-of-segment padding)
//!   i32   length              (= 4 [self] + 8 [txid] + body_len)
//!   i64   txid
//!   [body_len bytes]          op-specific fields, decoded by `opcodes::apply`
//!   i32   checksum            CRC32 over opcode+length+txid+body (not verified)
//! }
//! ```

pub mod format;
pub mod opcodes;

use std::fs;
use std::path::Path;

use crate::error::MergeError;
use crate::extras::Extras;
use crate::namespace::Namespace;
use crate::storage::EditSegment;

use format::Reader;

/// Replay every op in a single edit log segment file into `ns`, advancing
/// `ns.txid` to the txid of the last applied op.
pub fn replay_segment(
    ns: &mut Namespace,
    extras: &mut Extras,
    path: &Path,
) -> Result<(), MergeError> {
    let bytes = fs::read(path)?;
    let mut r = Reader::new(&bytes);

    let _layout_version = r.read_i32()?;
    let flags_len = r.read_i32()?;
    if flags_len != 0 {
        return Err(MergeError::Other(anyhow::anyhow!(
            "unsupported edit log layout flags (length={flags_len}) in {}",
            path.display()
        )));
    }

    loop {
        if r.is_empty() {
            break;
        }
        let opcode = r.read_u8()?;
        if opcode == opcodes::OP_INVALID {
            break;
        }
        let length = r.read_i32()?;
        if length < 12 {
            return Err(MergeError::Other(anyhow::anyhow!(
                "edit log op has invalid length {length} in {}",
                path.display()
            )));
        }
        let body_len = (length - 12) as usize;
        let txid = r.read_u64()?;
        let body = r.read_bytes(body_len)?;
        opcodes::apply(ns, extras, opcode, txid, body)?;
        let _checksum = r.read_i32()?;
        ns.txid = txid;
    }

    Ok(())
}

/// Replay a set of edit log segments into `ns`, in ascending `start_txid` order.
pub fn replay_all(
    ns: &mut Namespace,
    extras: &mut Extras,
    segs: &[EditSegment],
) -> Result<(), MergeError> {
    let mut ordered: Vec<&EditSegment> = segs.iter().collect();
    ordered.sort_by_key(|s| s.start_txid);
    for seg in ordered {
        replay_segment(ns, extras, &seg.path)?;
    }
    Ok(())
}
