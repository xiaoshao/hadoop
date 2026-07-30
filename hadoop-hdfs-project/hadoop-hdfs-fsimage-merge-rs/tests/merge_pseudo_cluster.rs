//! Optional live-storage acceptance: pure Rust only (no JVM, no `hdfs`, no
//! Java baseline).
//!
//! Set `FSIMAGE_MERGE_STORAGE` to a NameNode storage root or its `current/`
//! directory. If unset or missing, tests print `skip:` and return.
//!
//! ```bash
//! export FSIMAGE_MERGE_STORAGE=/path/to/namenode   # or .../current
//! cargo test --test merge_pseudo_cluster -- --nocapture
//! ```

use std::path::{Path, PathBuf};
use std::process::Command;

use fsimage_merge::fsimage;

fn storage_from_env() -> Option<PathBuf> {
    let p = PathBuf::from(std::env::var_os("FSIMAGE_MERGE_STORAGE")?);
    if p.exists() {
        Some(p)
    } else {
        eprintln!(
            "skip: FSIMAGE_MERGE_STORAGE does not exist: {}",
            p.display()
        );
        None
    }
}

fn run_merge(storage: &Path, output: &Path) -> u64 {
    let bin = env!("CARGO_BIN_EXE_fsimage-merge");
    let out = Command::new(bin)
        .arg("--storage")
        .arg(storage)
        .arg("--output")
        .arg(output)
        .arg("--force")
        .output()
        .expect("failed to spawn fsimage-merge");
    assert!(
        out.status.success(),
        "fsimage-merge failed: stdout={}\nstderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    stdout
        .lines()
        .find_map(|l| l.strip_prefix("Final txid: "))
        .unwrap_or_else(|| panic!("no 'Final txid:' line in stdout: {stdout}"))
        .trim()
        .parse()
        .expect("final txid not a number")
}

fn find_written_image(output_current: &Path, txid: u64) -> PathBuf {
    let path = output_current.join(format!("fsimage_{txid:019}"));
    assert!(
        path.is_file(),
        "expected written image at {}",
        path.display()
    );
    path
}

#[test]
fn merge_storage_roundtrips_via_rust_reader() {
    let Some(storage) = storage_from_env() else {
        eprintln!("skip: set FSIMAGE_MERGE_STORAGE to exercise live merge");
        return;
    };

    let out_dir = tempfile::tempdir().unwrap();
    let workdir = out_dir.path().join("work");
    let final_txid = run_merge(&storage, &workdir);
    assert!(final_txid > 0, "expected a positive final txid");

    let seen_txid = std::fs::read_to_string(workdir.join("current").join("seen_txid"))
        .expect("seen_txid missing")
        .trim()
        .parse::<u64>()
        .expect("seen_txid not a number");
    assert_eq!(
        seen_txid, final_txid,
        "seen_txid must equal image txid"
    );

    let leftover_inprogress: Vec<_> = std::fs::read_dir(workdir.join("current"))
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| {
            e.file_name()
                .to_str()
                .map(|n| n.starts_with("edits_inprogress_"))
                .unwrap_or(false)
        })
        .collect();
    assert!(
        leftover_inprogress.is_empty(),
        "in-progress edits must be removed after checkpoint: {leftover_inprogress:?}"
    );

    let rust_image = find_written_image(&workdir.join("current"), final_txid);
    let ns = fsimage::load(&rust_image).expect("rust reader must load written image");
    assert_eq!(ns.txid, final_txid);
    // Root itself is not listed in `paths()` (empty prefix); an empty child
    // set is valid. Successful load + matching txid is the gate.
    assert!(
        ns.last_inode_id() >= fsimage_merge::namespace::ROOT_INODE_ID,
        "namespace must retain at least the root inode id"
    );
}

#[test]
fn merge_with_output_leaves_original_storage_unmodified() {
    let Some(storage) = storage_from_env() else {
        eprintln!("skip: set FSIMAGE_MERGE_STORAGE to exercise live merge");
        return;
    };

    // Snapshot the `current/` directory whether STORAGE is root or current.
    let current = if storage.join("current").is_dir() {
        storage.join("current")
    } else {
        storage.clone()
    };
    if !current.is_dir() {
        eprintln!("skip: no current/ under {}", storage.display());
        return;
    }

    let before = snapshot(&current);

    let out_dir = tempfile::tempdir().unwrap();
    let workdir = out_dir.path().join("work");
    let final_txid = run_merge(&storage, &workdir);
    assert!(final_txid > 0);
    assert!(workdir.join("current").is_dir());

    let after = snapshot(&current);
    assert_eq!(before, after, "original storage current/ was modified");
}

fn snapshot(current: &Path) -> Vec<(PathBuf, u64)> {
    let mut out = Vec::new();
    collect(current, current, &mut out);
    out.sort();
    out
}

fn collect(root: &Path, dir: &Path, out: &mut Vec<(PathBuf, u64)>) {
    for entry in std::fs::read_dir(dir).expect("read_dir") {
        let entry = entry.expect("dir entry");
        let path = entry.path();
        let file_type = entry.file_type().expect("file_type");
        if file_type.is_dir() {
            collect(root, &path, out);
        } else {
            let size = entry.metadata().expect("metadata").len();
            let rel = path.strip_prefix(root).unwrap().to_path_buf();
            out.push((rel, size));
        }
    }
}
