use clap::Parser;
use std::path::PathBuf;

use crate::checkpoint;
use crate::storage;

#[derive(Parser, Debug)]
#[command(name = "fsimage-merge", about = "Offline merge fsimage + edits (HDFS 3.3.1)")]
pub struct Args {
    #[arg(long)]
    pub storage: PathBuf,
    #[arg(long)]
    pub output: Option<PathBuf>,
    #[arg(long, default_value_t = false)]
    pub force: bool,
}

pub fn run() -> anyhow::Result<()> {
    let args = Args::parse();
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();
    if !args.storage.exists() {
        anyhow::bail!("storage path does not exist: {}", args.storage.display());
    }

    storage::warn_if_locked(&storage::normalize_storage_root(&args.storage)?);

    let workdir = storage::prepare_workdir(&args.storage, args.output.as_deref(), args.force)?;
    let final_txid = checkpoint::merge_workdir(&workdir)?;

    println!("FsImage merge finished successfully for: {}", workdir.display());
    println!("Final txid: {final_txid}");
    Ok(())
}
