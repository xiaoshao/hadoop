FsImage merge helper (subproject layout)
========================================

The merge entry point lives in this module:

  hadoop-hdfs-fsimage-merge/src/main/java/org/apache/hadoop/hdfs/server/namenode/FsImageMergeTool.java

This directory also holds a convenience script:

  bin/hdfs-merge-fsimage

Build this module (or the full HDFS reactor), set HADOOP_HOME, prepend the
built JAR to HADOOP_CLASSPATH, then either:

  bin/hdfs-merge-fsimage --storage /path/to/namenode/dir

or, from inside the .../namenode/current directory:

  bin/hdfs-merge-fsimage --storage .

See --help on the tool for options. NameNode must not be writing the storage.

Optional --max-segments N: checkpoint after replaying at most N edit segment
files, then repeat until done (N >= 1). Omit to replay all remaining segments
in one round.

Examples:

  # Checkpoint every edit segment file (slow but resumable)
  hdfs-merge-fsimage --storage /path/to/nn --output /path/to/out --max-segments 1

  # Checkpoint every 1000 segment files
  hdfs-merge-fsimage --storage /path/to/nn --max-segments 1000

Maven (JDK 8, Hadoop 3.3.1):

  export JAVA_HOME=$(/usr/libexec/java_home -v 1.8)
  export HADOOP_HOME=/Users/zwshao/hadoop/hadoop-dist/target/hadoop-3.3.1
  mvn -pl :hadoop-hdfs-fsimage-merge -am package -DskipTests

Artifact: hadoop-hdfs-project/hadoop-hdfs-fsimage-merge/target/hadoop-hdfs-fsimage-merge-3.3.1.jar
