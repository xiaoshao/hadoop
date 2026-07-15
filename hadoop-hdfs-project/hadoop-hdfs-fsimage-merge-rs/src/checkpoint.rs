//! Offline `saveNamespace`-equivalent: load the latest fsimage, replay
//! newer edit log segments into it, and write out a new checkpoint image.
//!
//! Txid bookkeeping mirrors `FSImage#saveNamespace` /
//! `FSImage#getCorrectLastAppliedOrWrittenTxId`: the new image is named
//! after the last applied edit txid (`imageTxId`), and `seen_txid` is
//! written as `imageTxId + 1` (`FSImage#saveNamespace` calls
//! `storage.writeTransactionIdFileToStorage(imageTxId + 1)`), matching the
//! `fsimage_...60951` / `seen_txid=60952` Java baseline observed on the
//! pseudo-cluster acceptance data.

use std::fs;
use std::path::Path;

use tracing::info;

use crate::edits;
use crate::error::MergeError;
use crate::fsimage;
use crate::storage;

const SEEN_TXID_FILE: &str = "seen_txid";

/// Merge the latest fsimage with newer edit log segments under
/// `storage_root/current`, writing a new `fsimage_<txid>` (+ `.md5`) and
/// updating `seen_txid`. Returns the final applied txid (i.e. the new
/// image's own txid, matching its filename).
pub fn merge_workdir(storage_root: &Path) -> Result<u64, MergeError> {
    let current = storage_root.join("current");

    let latest = storage::latest_fsimage(&current)?;
    info!("loading base fsimage {}", latest.display());
    let mut ns = fsimage::load(&latest)?;

    let all_segs = storage::list_edit_segments(&current)?;
    let segs: Vec<_> = all_segs
        .into_iter()
        .filter(|s| s.start_txid > ns.txid)
        .collect();
    info!(
        "replaying {} edit segment(s) starting after txid {}",
        segs.len(),
        ns.txid
    );
    edits::replay_all(&mut ns, &segs)?;

    let final_txid = ns.txid;
    let image_path = current.join(format!("fsimage_{final_txid:019}"));
    fsimage::save(&image_path, &ns)?;
    info!("wrote {}", image_path.display());

    write_seen_txid(&current, final_txid + 1)?;

    Ok(final_txid)
}

fn write_seen_txid(current: &Path, txid: u64) -> Result<(), MergeError> {
    fs::write(current.join(SEEN_TXID_FILE), txid.to_string())?;
    Ok(())
}
