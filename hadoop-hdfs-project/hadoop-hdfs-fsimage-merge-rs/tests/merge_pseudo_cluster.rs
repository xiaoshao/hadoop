//! Acceptance test: run the real `fsimage-merge` binary against the local
//! pseudo-cluster storage and compare the result to the Java
//! `FsImageMergeTool` baseline using the real Hadoop 3.3.6 `hdfs oiv` tool.
//!
//! This is a black-box, environment-dependent test: it needs a JDK 21 and a
//! built Hadoop 3.3.6 distribution to run `hdfs oiv`, plus the fixture data
//! under `run/pseudo-hdfs/` (not checked into git). If either is missing,
//! the tests print a `skip:` message and pass trivially, matching the style
//! of the other fixture-dependent tests in this crate
//! (`tests/fsimage_write_roundtrip.rs`).
//!
//! To run for real:
//! ```bash
//! export JAVA_HOME=$(/usr/libexec/java_home -v 21)
//! export HADOOP_HOME=/Users/zwshao/hadoop/hadoop-dist/target/hadoop-3.3.6
//! cargo test --test merge_pseudo_cluster -- --nocapture
//! ```
//!
//! ## Approved txid delta vs. Java (see Task 6 report / design doc)
//!
//! Java's `FsImageMergeTool` drives a full `FSNamesystem.loadFromDisk` +
//! `FSImage.saveNamespace`, which *opens* a new edit log segment during
//! load (`OP_START_LOG_SEGMENT`) and then *closes* it during save
//! (`OP_END_LOG_SEGMENT`) before computing the checkpoint's `imageTxId`.
//! Those two segment-boundary transactions are side effects of driving a
//! real `FSEditLog`, not part of the input data. This Rust tool is a pure
//! offline merge that never opens/writes edit log segments, so it correctly
//! stops at the last txid actually present in the input
//! (`edits_inprogress_0000000000000060949`, whose only real op is
//! `OP_START_LOG_SEGMENT` at txid 60949).
//!
//! After writing the image it also makes the storage NameNode-bootable:
//! `seen_txid = imageTxId` (not `+ 1`) and removes consumed
//! `edits_inprogress_*` files. Java can write `seen_txid = imageTxId + 1`
//! only because it opens a matching fresh edit segment at that txid.
//!
//! On this fixture that means:
//!
//! - Java image txid: **60951**, `seen_txid` = 60952 (with covering edits)
//! - Rust image txid: **60949**, `seen_txid` = 60949 (`JAVA_TXID - 2`)
//!
//! This is a structural, documented difference, not a bug — we assert the
//! exact delta below rather than aligning the two ad hoc.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::process::Command;

const STORAGE: &str = "/Users/zwshao/hadoop/run/pseudo-hdfs/namenode/current";
const JAVA_IMAGE: &str =
    "/Users/zwshao/hadoop/run/pseudo-hdfs/namenode/result/current/fsimage_0000000000000060951";
const APPROVED_TXID_DELTA: u64 = 2;

struct HadoopEnv {
    hdfs_bin: PathBuf,
    java_home: String,
    hadoop_home: PathBuf,
}

/// Locate a usable `hdfs` binary + `JAVA_HOME`. Returns `None` (causing the
/// caller to skip) rather than failing, since this test's toolchain lives
/// outside the Rust workspace and isn't guaranteed to be present in every
/// environment that runs `cargo test`.
fn hadoop_env() -> Option<HadoopEnv> {
    let hadoop_home = std::env::var_os("HADOOP_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/Users/zwshao/hadoop/hadoop-dist/target/hadoop-3.3.6"));
    let hdfs_bin = hadoop_home.join("bin").join("hdfs");
    if !hdfs_bin.is_file() {
        eprintln!(
            "skip: hdfs binary not found at {} (set HADOOP_HOME)",
            hdfs_bin.display()
        );
        return None;
    }

    let java_home = match std::env::var("JAVA_HOME") {
        Ok(v) => v,
        Err(_) => {
            eprintln!("skip: JAVA_HOME not set");
            return None;
        }
    };

    Some(HadoopEnv {
        hdfs_bin,
        java_home,
        hadoop_home,
    })
}

impl HadoopEnv {
    /// Run `hdfs oiv -i <image> -o <out_tsv> -p Delimited`.
    fn oiv_delimited(&self, image: &Path, out_tsv: &Path) {
        let path_var = format!(
            "{}/bin:{}/bin:{}",
            self.java_home,
            self.hadoop_home.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let output = Command::new(&self.hdfs_bin)
            .args(["oiv", "-i"])
            .arg(image)
            .arg("-o")
            .arg(out_tsv)
            .args(["-p", "Delimited"])
            .env("JAVA_HOME", &self.java_home)
            .env("HADOOP_HOME", &self.hadoop_home)
            .env("PATH", path_var)
            .output()
            .expect("failed to spawn hdfs oiv");
        assert!(
            output.status.success(),
            "hdfs oiv -i {} failed: stdout={}\nstderr={}",
            image.display(),
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

/// (path, kind) pairs from an `hdfs oiv -p Delimited` TSV, where `kind` is
/// the leading permission character (`d` for directory, `-` for file).
fn paths_and_kinds(tsv_path: &Path) -> HashSet<(String, char)> {
    let text = std::fs::read_to_string(tsv_path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", tsv_path.display()));
    text.lines()
        .skip(1) // header
        .filter(|l| !l.is_empty())
        .map(|line| {
            let cols: Vec<&str> = line.split('\t').collect();
            let path = cols[0].to_string();
            let kind = cols[9]
                .chars()
                .next()
                .unwrap_or_else(|| panic!("empty permission column in line: {line}"));
            (path, kind)
        })
        .collect()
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
    assert!(path.is_file(), "expected written image at {}", path.display());
    path
}

/// Step 3 (brief): integration test PASS — Rust merge output matches the
/// Java baseline's inode path set and file/dir kinds, and lands at the
/// approved txid delta.
#[test]
fn merge_pseudo_cluster_matches_java_paths_and_txid() {
    let storage = PathBuf::from(STORAGE);
    let java_image = PathBuf::from(JAVA_IMAGE);
    if !storage.exists() || !java_image.exists() {
        eprintln!("skip: pseudo-cluster fixture data missing");
        return;
    }
    let Some(env) = hadoop_env() else { return };

    let out_dir = tempfile::tempdir().unwrap();
    let workdir = out_dir.path().join("work");
    let final_txid = run_merge(&storage, &workdir);

    let java_txid: u64 = java_image
        .file_name()
        .and_then(|n| n.to_str())
        .and_then(|n| n.strip_prefix("fsimage_"))
        .and_then(|n| n.parse().ok())
        .expect("could not parse java baseline txid from filename");

    assert_eq!(
        final_txid + APPROVED_TXID_DELTA,
        java_txid,
        "rust txid should trail java's by the approved delta (open+close \
         edit log segment during Java's loadFromDisk/saveNamespace); \
         rust={final_txid} java={java_txid}"
    );
    // Pin the concrete fixture values too, so a change here is visible as
    // an intentional update rather than a silently-shifting delta.
    assert_eq!(final_txid, 60949, "rust final txid drifted for this fixture");
    assert_eq!(java_txid, 60951, "java baseline txid drifted for this fixture");

    let seen_txid = std::fs::read_to_string(workdir.join("current").join("seen_txid"))
        .expect("seen_txid missing")
        .trim()
        .parse::<u64>()
        .expect("seen_txid not a number");
    assert_eq!(
        seen_txid, final_txid,
        "seen_txid must equal image txid so NameNode does not demand a missing edit"
    );

    // Consumed in-progress segments must not remain (would cause edit-gap on NN start).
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

    let rust_tsv = out_dir.path().join("rust.tsv");
    let java_tsv = out_dir.path().join("java.tsv");
    env.oiv_delimited(&rust_image, &rust_tsv);
    env.oiv_delimited(&java_image, &java_tsv);

    let rust_paths = paths_and_kinds(&rust_tsv);
    let java_paths = paths_and_kinds(&java_tsv);

    assert!(!rust_paths.is_empty(), "rust image produced no inodes");
    assert_eq!(
        rust_paths, java_paths,
        "path set / file-vs-dir kinds differ from Java baseline"
    );
}

/// Step "Smoke" (brief / design doc §Testing): `--output` + `--force` must
/// leave the original storage's `current/` untouched — the tool only ever
/// reads from `--storage`, copying into `--output` before merging there.
#[test]
fn merge_with_output_leaves_original_storage_unmodified() {
    let storage = PathBuf::from(STORAGE);
    if !storage.exists() {
        eprintln!("skip: pseudo-cluster fixture data missing");
        return;
    }

    let before = snapshot(&storage);

    let out_dir = tempfile::tempdir().unwrap();
    let workdir = out_dir.path().join("work");
    let final_txid = run_merge(&storage, &workdir);
    assert!(final_txid > 0);
    // Merge output must land under --output, never under --storage.
    assert!(workdir.join("current").is_dir());

    let after = snapshot(&storage);
    assert_eq!(before, after, "original storage current/ was modified");
}

/// Deterministic (relative path, size in bytes) snapshot of every file
/// under a NameNode storage `current/` directory, used to prove the merge
/// left it untouched. `STORAGE` already points at `current/` itself (both
/// storage-root and `current/`-dir forms are accepted by the CLI, but the
/// snapshot needs the actual directory being watched).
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
