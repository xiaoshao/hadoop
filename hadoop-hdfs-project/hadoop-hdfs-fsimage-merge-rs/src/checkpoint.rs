//! Offline `saveNamespace`-equivalent: load the latest fsimage, replay
//! newer edit log segments into it, and write out a new checkpoint image.
//!
//! Txid bookkeeping for a bootable offline checkpoint:
//! - The new image is named after the last applied edit txid (`imageTxId`).
//! - `seen_txid` is written as **`imageTxId`** (not `imageTxId + 1`).
//! - All `edits_inprogress_*` files are removed: their contents are already
//!   in the new image, and leaving them would make NameNode finalize a stale
//!   segment and then demand a missing `imageTxId + 1` edit (edit gap).
//!
//! Offline tools that drive a live NameNode `saveNamespace` may write
//! `seen_txid = imageTxId + 1` because they also open a fresh edit segment
//! at that txid. This offline tool does not open edit segments, so matching
//! `+ 1` without that segment is incorrect and prevents NameNode from
//! starting on the merge output.

use std::fs;
use std::path::Path;

use tracing::info;

use crate::edits;
use crate::error::MergeError;
use crate::extras::Extras;
use crate::fsimage;
use crate::storage;
use crate::storage::EditSegment;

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
    validate_no_gaps(&segs, ns.txid)?;
    info!(
        "replaying {} edit segment(s) starting after txid {}",
        segs.len(),
        ns.txid
    );
    let mut extras = Extras::default();
    edits::replay_all(&mut ns, &mut extras, &segs)?;
    if extras.deferred_ops > 0 || !extras.master_keys.is_empty() {
        info!(
            "extras after replay: deferred_ops={}, master_keys={}",
            extras.deferred_ops,
            extras.master_keys.len()
        );
    }

    let final_txid = ns.txid;
    let image_path = current.join(format!("fsimage_{final_txid:019}"));
    fsimage::save(&image_path, &ns)?;
    info!("wrote {}", image_path.display());

    finalize_storage_after_checkpoint(&current, final_txid)?;

    Ok(final_txid)
}

/// Make `current/` NameNode-bootable after writing `fsimage_<final_txid>`:
/// drop consumed in-progress edit segments and align `seen_txid` to the image.
fn finalize_storage_after_checkpoint(current: &Path, final_txid: u64) -> Result<(), MergeError> {
    remove_inprogress_edit_segments(current)?;
    write_seen_txid(current, final_txid)?;
    info!(
        "checkpoint storage finalized: seen_txid={final_txid}, in-progress edits removed"
    );
    Ok(())
}

fn remove_inprogress_edit_segments(current: &Path) -> Result<(), MergeError> {
    for entry in fs::read_dir(current)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if name.starts_with("edits_inprogress_") {
            info!("removing consumed {}", entry.path().display());
            fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

fn write_seen_txid(current: &Path, txid: u64) -> Result<(), MergeError> {
    fs::write(current.join(SEEN_TXID_FILE), txid.to_string())?;
    Ok(())
}

/// Verify that `segs` (already filtered to `start_txid > base_txid` and
/// sorted ascending by `start_txid`, per `storage::list_edit_segments`) form
/// an unbroken chain of edit history starting right after `base_txid`, per
/// the design doc's "Missing edit segment / txid gap -> Fail" requirement.
///
/// - If there are no surviving segments, the base image is already
///   up to date; that's fine.
/// - Otherwise the first segment must start exactly at `base_txid + 1`
///   (no gap between the loaded fsimage and the first replayed edit).
/// - Every finalized segment (`end_txid = Some(e)`) must be immediately
///   followed by a segment starting at `e + 1`.
/// - An in-progress segment (`end_txid = None`) has no defined end txid, so
///   it must be the last segment in the chain.
fn validate_no_gaps(segs: &[EditSegment], base_txid: u64) -> Result<(), MergeError> {
    let Some(first) = segs.first() else {
        return Ok(());
    };

    if first.start_txid != base_txid + 1 {
        return Err(MergeError::EditGap {
            expected: base_txid + 1,
            found: first.start_txid,
        });
    }

    for i in 0..segs.len() - 1 {
        let cur = &segs[i];
        let next = &segs[i + 1];
        let Some(end) = cur.end_txid else {
            return Err(MergeError::Other(anyhow::anyhow!(
                "in-progress edit segment {} must be the last edit log segment, \
                 but {} more segment(s) follow it (starting at txid {})",
                cur.path.display(),
                segs.len() - i - 1,
                next.start_txid
            )));
        };
        if next.start_txid != end + 1 {
            return Err(MergeError::EditGap {
                expected: end + 1,
                found: next.start_txid,
            });
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use tempfile::tempdir;

    fn seg(start: u64, end: Option<u64>) -> EditSegment {
        EditSegment {
            path: PathBuf::from(format!("edits_{start}")),
            start_txid: start,
            end_txid: end,
            in_progress: end.is_none(),
        }
    }

    #[test]
    fn finalize_storage_sets_seen_txid_to_image_and_drops_inprogress() {
        let d = tempdir().unwrap();
        let current = d.path().join("current");
        fs::create_dir_all(&current).unwrap();
        fs::write(current.join("edits_inprogress_0000000000000000100"), b"x").unwrap();
        fs::write(current.join("edits_0000000000000000090-0000000000000000099"), b"y").unwrap();
        fs::write(current.join("seen_txid"), b"101").unwrap();

        finalize_storage_after_checkpoint(&current, 100).unwrap();

        let seen = fs::read_to_string(current.join("seen_txid")).unwrap();
        assert_eq!(seen, "100");
        assert!(!current
            .join("edits_inprogress_0000000000000000100")
            .exists());
        assert!(current
            .join("edits_0000000000000000090-0000000000000000099")
            .exists());
    }

    #[test]
    fn validate_no_gaps_accepts_empty_segments() {
        assert!(validate_no_gaps(&[], 100).is_ok());
    }

    #[test]
    fn validate_no_gaps_accepts_contiguous_finalized_segments() {
        let segs = vec![seg(101, Some(105)), seg(106, Some(110)), seg(111, Some(120))];
        assert!(validate_no_gaps(&segs, 100).is_ok());
    }

    #[test]
    fn validate_no_gaps_accepts_trailing_in_progress_segment() {
        let segs = vec![seg(101, Some(105)), seg(106, None)];
        assert!(validate_no_gaps(&segs, 100).is_ok());
    }

    #[test]
    fn validate_no_gaps_rejects_gap_before_first_segment() {
        let segs = vec![seg(105, Some(110))];
        let err = validate_no_gaps(&segs, 100).unwrap_err();
        match err {
            MergeError::EditGap { expected, found } => {
                assert_eq!(expected, 101);
                assert_eq!(found, 105);
            }
            other => panic!("expected EditGap, got {other:?}"),
        }
    }

    #[test]
    fn validate_no_gaps_rejects_gap_between_segments() {
        let segs = vec![seg(101, Some(105)), seg(108, Some(110))];
        let err = validate_no_gaps(&segs, 100).unwrap_err();
        match err {
            MergeError::EditGap { expected, found } => {
                assert_eq!(expected, 106);
                assert_eq!(found, 108);
            }
            other => panic!("expected EditGap, got {other:?}"),
        }
    }

    #[test]
    fn validate_no_gaps_rejects_overlap_between_segments() {
        // end=105 means the next segment must start at 106, not re-cover 104.
        let segs = vec![seg(101, Some(105)), seg(104, Some(110))];
        let err = validate_no_gaps(&segs, 100).unwrap_err();
        assert!(matches!(err, MergeError::EditGap { .. }));
    }

    #[test]
    fn validate_no_gaps_rejects_in_progress_segment_not_last() {
        let segs = vec![seg(101, None), seg(106, Some(110))];
        let err = validate_no_gaps(&segs, 100).unwrap_err();
        assert!(matches!(err, MergeError::Other(_)), "got {err:?}");
        assert!(err.to_string().contains("must be the last"));
    }
}
