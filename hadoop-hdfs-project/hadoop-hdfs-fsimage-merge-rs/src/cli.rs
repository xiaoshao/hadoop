use clap::Parser;
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(name = "fsimage-merge", about = "Offline merge fsimage + edits (HDFS 3.3.6)")]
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
    // Task 2+ will implement merge; for now require --storage exists
    if !args.storage.exists() {
        anyhow::bail!("storage path does not exist: {}", args.storage.display());
    }
    println!("FsImage merge CLI scaffold OK for: {}", args.storage.display());
    Ok(())
}
