use crate::error::MergeError;
use std::fs;
use std::path::{Path, PathBuf};
use tracing::warn;

const LOCK_FILE: &str = "in_use.lock";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EditSegment {
    pub path: PathBuf,
    pub start_txid: u64,
    pub end_txid: Option<u64>,
    pub in_progress: bool,
}

/// Accept either the NameNode storage root (directory containing `current/`)
/// or the `current` directory itself.
pub fn normalize_storage_root(path: &Path) -> Result<PathBuf, MergeError> {
    let abs = path
        .canonicalize()
        .map_err(|_| MergeError::InvalidStorage(path.to_path_buf()))?;

    if abs.join("current").is_dir() {
        return Ok(abs);
    }

    if abs.file_name().and_then(|n| n.to_str()) == Some("current") && abs.is_dir() {
        if let Some(parent) = abs.parent() {
            let canonical_child = parent
                .join("current")
                .canonicalize()
                .map_err(|_| MergeError::InvalidStorage(path.to_path_buf()))?;
            if canonical_child == abs {
                return parent
                    .canonicalize()
                    .map_err(|_| MergeError::InvalidStorage(path.to_path_buf()));
            }
        }
    }

    Err(MergeError::InvalidStorage(path.to_path_buf()))
}

pub fn prepare_workdir(
    storage: &Path,
    output: Option<&Path>,
    force: bool,
) -> Result<PathBuf, MergeError> {
    let storage_root = normalize_storage_root(storage)?;

    let Some(output) = output else {
        return Ok(storage_root);
    };

    if paths_equal(&storage_root, output)? {
        return Err(MergeError::InvalidStorage(output.to_path_buf()));
    }

    // Reject output under storage (e.g. --storage .../namenode/current → root
    // .../namenode, --output .../namenode/result-rs). Otherwise copy_dir_all
    // creates the destination inside the source and recursively nests forever.
    if is_path_inside(&storage_root, output)? {
        return Err(MergeError::OutputInsideStorage(output.to_path_buf()));
    }

    if output.exists() {
        if !force {
            return Err(MergeError::OutputExists(output.to_path_buf()));
        }
        fs::remove_dir_all(output)?;
    }

    if let Some(parent) = output.parent() {
        fs::create_dir_all(parent)?;
    }

    copy_dir_all(&storage_root, output)?;
    Ok(output.to_path_buf())
}

pub fn list_fsimages(current: &Path) -> Result<Vec<PathBuf>, MergeError> {
    let mut images = Vec::new();
    for entry in fs::read_dir(current)? {
        let entry = entry?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if parse_fsimage_txid(name).is_some() {
            images.push(path);
        }
    }
    images.sort_by_key(|p| {
        p.file_name()
            .and_then(|n| n.to_str())
            .and_then(parse_fsimage_txid)
            .unwrap_or(0)
    });
    Ok(images)
}

pub fn latest_fsimage(current: &Path) -> Result<PathBuf, MergeError> {
    let images = list_fsimages(current)?;
    images
        .into_iter()
        .max_by_key(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .and_then(parse_fsimage_txid)
                .unwrap_or(0)
        })
        .ok_or_else(|| MergeError::InvalidStorage(current.to_path_buf()))
}

pub fn list_edit_segments(current: &Path) -> Result<Vec<EditSegment>, MergeError> {
    let mut segments = Vec::new();
    for entry in fs::read_dir(current)? {
        let entry = entry?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if let Some((start, end, in_progress)) = parse_edit_segment(name) {
            segments.push(EditSegment {
                path,
                start_txid: start,
                end_txid: end,
                in_progress,
            });
        }
    }
    segments.sort_by_key(|s| s.start_txid);
    Ok(segments)
}

pub fn warn_if_locked(storage_root: &Path) {
    let root_lock = storage_root.join(LOCK_FILE);
    if root_lock.is_file() {
        warn!(
            "NameNode storage lock file exists ({}); NameNode may be running",
            root_lock.display()
        );
    }

    let current_lock = storage_root.join("current").join("..").join(LOCK_FILE);
    if current_lock.is_file() && !same_file(&root_lock, &current_lock) {
        warn!(
            "NameNode storage lock file exists ({}); NameNode may be running",
            current_lock.display()
        );
    }
}

fn same_file(a: &Path, b: &Path) -> bool {
    match (a.canonicalize(), b.canonicalize()) {
        (Ok(a), Ok(b)) => a == b,
        _ => a == b,
    }
}

fn parse_fsimage_txid(name: &str) -> Option<u64> {
    let rest = name.strip_prefix("fsimage_")?;
    if rest.len() != 19 || !rest.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    rest.parse().ok()
}

fn parse_edit_segment(name: &str) -> Option<(u64, Option<u64>, bool)> {
    if let Some(rest) = name.strip_prefix("edits_inprogress_") {
        if rest.len() == 19 && rest.chars().all(|c| c.is_ascii_digit()) {
            return Some((rest.parse().ok()?, None, true));
        }
        return None;
    }

    let rest = name.strip_prefix("edits_")?;
    let (start, end) = rest.split_once('-')?;
    if start.len() != 19
        || end.len() != 19
        || !start.chars().all(|c| c.is_ascii_digit())
        || !end.chars().all(|c| c.is_ascii_digit())
    {
        return None;
    }
    Some((start.parse().ok()?, Some(end.parse().ok()?), false))
}

fn paths_equal(a: &Path, b: &Path) -> Result<bool, MergeError> {
    let a_canon = a
        .canonicalize()
        .unwrap_or_else(|_| a.to_path_buf());
    let b_canon = b
        .canonicalize()
        .unwrap_or_else(|_| b.to_path_buf());
    Ok(a_canon == b_canon)
}

/// True if `maybe_child` is the same as `parent` or lies strictly under it.
fn is_path_inside(parent: &Path, maybe_child: &Path) -> Result<bool, MergeError> {
    let parent_canon = parent
        .canonicalize()
        .unwrap_or_else(|_| parent.to_path_buf());
    let child_canon = if maybe_child.exists() {
        maybe_child
            .canonicalize()
            .unwrap_or_else(|_| maybe_child.to_path_buf())
    } else if let Some(p) = maybe_child.parent() {
        // Output may not exist yet; resolve via existing parent + file name.
        let parent_of_child = if p.as_os_str().is_empty() {
            PathBuf::from(".")
        } else if p.exists() {
            p.canonicalize().unwrap_or_else(|_| p.to_path_buf())
        } else {
            p.to_path_buf()
        };
        parent_of_child.join(maybe_child.file_name().unwrap_or_default())
    } else {
        maybe_child.to_path_buf()
    };

    Ok(child_canon.starts_with(&parent_canon))
}

fn copy_dir_all(src: &Path, dst: &Path) -> Result<(), MergeError> {
    fs::create_dir_all(dst)?;
    let dst_canon = dst.canonicalize().unwrap_or_else(|_| dst.to_path_buf());
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let src_path = entry.path();
        // Skip the destination if it appears as a child of src mid-copy
        // (destination created inside source tree).
        if let Ok(src_canon) = src_path.canonicalize() {
            if src_canon == dst_canon || src_canon.starts_with(&dst_canon) {
                continue;
            }
        }
        let file_type = entry.file_type()?;
        let dst_path = dst.join(entry.file_name());
        if file_type.is_dir() {
            copy_dir_all(&src_path, &dst_path)?;
        } else {
            fs::copy(&src_path, &dst_path)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::tempdir;

    #[test]
    fn prepare_workdir_returns_storage_when_no_output() {
        let d = tempdir().unwrap();
        let root = d.path().join("nn");
        fs::create_dir_all(root.join("current")).unwrap();
        let got = prepare_workdir(&root, None, false).unwrap();
        assert_eq!(got, root.canonicalize().unwrap());
    }

    #[test]
    fn prepare_workdir_copies_storage_to_output() {
        let d = tempdir().unwrap();
        let root = d.path().join("nn");
        let cur = root.join("current");
        fs::create_dir_all(&cur).unwrap();
        fs::write(cur.join("VERSION"), b"v1").unwrap();
        fs::write(root.join("in_use.lock"), b"").unwrap();

        let out = d.path().join("work");
        let got = prepare_workdir(&root, Some(&out), false).unwrap();
        assert_eq!(got, out);
        assert!(out.join("current").join("VERSION").is_file());
        assert!(out.join("in_use.lock").is_file());
    }

    #[test]
    fn prepare_workdir_rejects_existing_output_without_force() {
        let d = tempdir().unwrap();
        let root = d.path().join("nn");
        fs::create_dir_all(root.join("current")).unwrap();
        let out = d.path().join("work");
        fs::create_dir_all(&out).unwrap();

        let err = prepare_workdir(&root, Some(&out), false).unwrap_err();
        assert!(matches!(err, MergeError::OutputExists(_)));
    }

    #[test]
    fn prepare_workdir_rejects_output_same_as_storage() {
        let d = tempdir().unwrap();
        let root = d.path().join("nn");
        fs::create_dir_all(root.join("current")).unwrap();
        let canon = root.canonicalize().unwrap();

        let err = prepare_workdir(&root, Some(&canon), false).unwrap_err();
        assert!(matches!(err, MergeError::InvalidStorage(_)));
    }

    #[test]
    fn prepare_workdir_rejects_output_inside_storage() {
        let d = tempdir().unwrap();
        let root = d.path().join("nn");
        fs::create_dir_all(root.join("current")).unwrap();
        let out = root.join("result-rs");

        let err = prepare_workdir(&root, Some(&out), false).unwrap_err();
        assert!(matches!(err, MergeError::OutputInsideStorage(_)));
    }

    #[test]
    fn prepare_workdir_rejects_output_inside_normalized_storage() {
        // --storage .../nn/current normalizes to .../nn; output under nn must fail.
        let d = tempdir().unwrap();
        let root = d.path().join("nn");
        let current = root.join("current");
        fs::create_dir_all(&current).unwrap();
        let out = root.join("result-rs");

        let err = prepare_workdir(&current, Some(&out), false).unwrap_err();
        assert!(matches!(err, MergeError::OutputInsideStorage(_)));
    }

    #[test]
    fn prepare_workdir_force_replaces_stale_output() {
        let d = tempdir().unwrap();
        let root = d.path().join("nn");
        let cur = root.join("current");
        fs::create_dir_all(&cur).unwrap();
        fs::write(cur.join("VERSION"), b"fresh").unwrap();

        let out = d.path().join("work");
        fs::create_dir_all(out.join("current")).unwrap();
        fs::write(out.join("current").join("VERSION"), b"stale").unwrap();
        fs::write(out.join("stale_marker"), b"leftover").unwrap();

        let got = prepare_workdir(&root, Some(&out), true).unwrap();
        assert_eq!(got, out);
        assert_eq!(
            fs::read_to_string(out.join("current").join("VERSION")).unwrap(),
            "fresh"
        );
        assert!(!out.join("stale_marker").exists());
    }
}
