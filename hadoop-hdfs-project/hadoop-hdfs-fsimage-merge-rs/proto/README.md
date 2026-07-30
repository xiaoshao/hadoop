# Vendored HDFS protobuf schemas

Copies of the `.proto` files needed to encode/decode uncompressed protobuf
fsimage files. Kept inside this crate so `cargo build` does **not** depend
on Java sources, Maven modules, or a Hadoop distribution.

Refresh from an HDFS tree when the on-disk image format changes (check
`layoutVersion` / `fsimage.proto` docs), e.g.:

```bash
cp ../hadoop-hdfs/src/main/proto/fsimage.proto proto/
cp ../hadoop-hdfs/src/main/proto/{fsimage,editlog}.proto proto/
cp ../hadoop-hdfs-client/src/main/proto/{hdfs,acl,xattr}.proto proto/

cp ../../hadoop-common-project/hadoop-common/src/main/proto/Security.proto proto/
```
