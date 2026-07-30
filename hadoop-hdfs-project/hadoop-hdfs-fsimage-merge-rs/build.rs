//! Compiles the subset of HDFS protobuf schemas needed to parse an
//! fsimage. Schemas are **vendored** under `proto/` in this crate so the
//! build does not depend on sibling Java module trees or a JVM.
//!
//! Requires a `protoc` binary on `PATH` (or pointed to via the `PROTOC`
//! env var); on macOS: `brew install protobuf`.

use std::path::PathBuf;

fn main() {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let proto_dir = manifest_dir.join("proto");
    let fsimage_proto = proto_dir.join("fsimage.proto");
    let editlog_proto = proto_dir.join("editlog.proto");

    prost_build::Config::new()
        .compile_protos(&[&fsimage_proto, &editlog_proto], &[&proto_dir])
        .expect(
            "failed to compile fsimage/editlog protos; is `protoc` on PATH? (brew install protobuf)",
        );

    for name in [
        "fsimage.proto",
        "editlog.proto",
        "hdfs.proto",
        "acl.proto",
        "xattr.proto",
        "Security.proto",
    ] {
        println!(
            "cargo:rerun-if-changed={}",
            proto_dir.join(name).display()
        );
    }
}
