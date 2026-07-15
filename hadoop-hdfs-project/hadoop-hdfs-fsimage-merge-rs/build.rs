//! Compiles the subset of Hadoop's protobuf schemas needed to parse an
//! fsimage: `fsimage.proto` (hadoop-hdfs) plus its transitive imports
//! `hdfs.proto` / `acl.proto` / `xattr.proto` (hadoop-hdfs-client) and
//! `Security.proto` (hadoop-common), which mirrors the include path Maven
//! sets up for the Java build (see each module's protobuf-maven-plugin
//! config).
//!
//! Requires a `protoc` binary on `PATH` (or pointed to via the `PROTOC`
//! env var); on macOS: `brew install protobuf`.

use std::path::PathBuf;

fn main() {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));

    let hdfs_proto_dir = manifest_dir.join("../hadoop-hdfs/src/main/proto");
    let hdfs_client_proto_dir = manifest_dir.join("../hadoop-hdfs-client/src/main/proto");
    let common_proto_dir =
        manifest_dir.join("../../hadoop-common-project/hadoop-common/src/main/proto");

    let fsimage_proto = hdfs_proto_dir.join("fsimage.proto");

    prost_build::Config::new()
        .compile_protos(
            &[&fsimage_proto],
            &[&hdfs_proto_dir, &hdfs_client_proto_dir, &common_proto_dir],
        )
        .expect(
            "failed to compile fsimage.proto; is `protoc` on PATH? (brew install protobuf)",
        );

    println!("cargo:rerun-if-changed={}", fsimage_proto.display());
    println!(
        "cargo:rerun-if-changed={}",
        hdfs_client_proto_dir.join("hdfs.proto").display()
    );
    println!(
        "cargo:rerun-if-changed={}",
        hdfs_client_proto_dir.join("acl.proto").display()
    );
    println!(
        "cargo:rerun-if-changed={}",
        hdfs_client_proto_dir.join("xattr.proto").display()
    );
    println!(
        "cargo:rerun-if-changed={}",
        common_proto_dir.join("Security.proto").display()
    );
}
