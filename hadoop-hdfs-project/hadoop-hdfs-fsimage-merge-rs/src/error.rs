use crate::namespace::NamespaceError;
use std::path::PathBuf;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum MergeError {
    #[error("not a NameNode storage root or current/: {0}")]
    InvalidStorage(PathBuf),
    #[error("output exists (use --force): {0}")]
    OutputExists(PathBuf),
    #[error(
        "output path must not be inside the storage directory (copying would recurse): {0}"
    )]
    OutputInsideStorage(PathBuf),
    #[error("unsupported edit opcode {opcode} at txid {txid}")]
    UnsupportedOpcode { opcode: u8, txid: u64 },
    #[error("compressed fsimage not supported (codec={0})")]
    CompressedImage(String),
    #[error(
        "missing edit log segment(s): expected the next segment to start at txid {expected}, \
         but found {found}"
    )]
    EditGap { expected: u64, found: u64 },
    #[error(transparent)]
    Namespace(#[from] NamespaceError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Other(#[from] anyhow::Error),
}
