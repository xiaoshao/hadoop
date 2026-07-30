//! Reading HDFS `fsimage_*` files (protobuf format, layout version -66+).
//!
//! On-disk layout, from `fsimage.proto`'s doc comment and
//! `FSImageUtil`/`FSImageFormatProtobuf` (hadoop-hdfs):
//!
//! ```text
//! MAGIC "HDFSIMG1" | SECTION bytes... | <FileSummary> (delimited) | u32 BE summaryLength
//! ```
//!
//! `summaryLength` counts the delimited `FileSummary` bytes (varint length
//! prefix + message), *not* the trailing 4-byte length field itself.
//! `FileSummary.sections` then points (by byte offset/length) at each named
//! section; every message inside a section is itself length-delimited and
//! repeats until the section's byte range is exhausted.

pub mod reader;
pub mod writer;

// The generated code cross-references types via `super`/`super::super`
// following the protobuf package nesting (`hadoop.hdfs.fsimage` sits
// inside `hadoop.hdfs`, e.g. `INodeFile.blocks: Vec<hadoop::hdfs::BlockProto>`),
// so the Rust module tree here must mirror that nesting exactly.
#[allow(clippy::all)]
pub mod proto {
    pub mod hadoop {
        pub mod common {
            include!(concat!(env!("OUT_DIR"), "/hadoop.common.rs"));
        }
        pub mod hdfs {
            include!(concat!(env!("OUT_DIR"), "/hadoop.hdfs.rs"));
            pub mod fsimage {
                include!(concat!(env!("OUT_DIR"), "/hadoop.hdfs.fsimage.rs"));
            }
        }
    }
}

pub use reader::load;
pub use writer::save;
