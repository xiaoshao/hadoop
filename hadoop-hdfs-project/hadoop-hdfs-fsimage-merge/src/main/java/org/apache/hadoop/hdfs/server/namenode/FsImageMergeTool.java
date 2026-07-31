/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.hdfs.server.namenode;

import java.io.File;
import java.io.PrintStream;
import java.util.List;

import org.apache.commons.io.FileUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSUtil;
import org.apache.hadoop.hdfs.HAUtil;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants.NamenodeRole;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants.StartupOption;
import org.apache.hadoop.hdfs.server.namenode.FileJournalManager.EditLogFile;
import org.apache.hadoop.security.UserGroupInformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Offline tool: load latest fsimage plus pending edit segments from a NameNode
 * storage directory, then write a new checkpoint via a non-writable
 * {@link FSImage#saveNamespace(FSNamesystem)} path (no {@code edits_inprogress_*}
 * created by the save).
 * <p>
 * Must be run while NameNode (and journal nodes if any) are <b>not</b> writing
 * the same storage. Prefer a copy of the {@code current} parent directory.
 * <p>
 * Kept in package {@code org.apache.hadoop.hdfs.server.namenode} so it can use
 * package-private NameNode APIs.
 */
public final class FsImageMergeTool {

  private static final Logger LOG = LoggerFactory.getLogger(FsImageMergeTool.class);

  private FsImageMergeTool() {
  }

  public static void main(String[] args) throws Exception {
    if (args.length == 0 || hasHelp(args)) {
      printUsage(System.out);
      System.exit(0);
    }
    File storageRoot = null;
    File outputRoot = null;
    boolean force = false;
    Integer maxSegments = null;
    for (int i = 0; i < args.length; i++) {
      String a = args[i];
      if ("--storage".equals(a) && i + 1 < args.length) {
        storageRoot = new File(args[++i]).getAbsoluteFile();
      } else if ("--output".equals(a) && i + 1 < args.length) {
        outputRoot = new File(args[++i]).getAbsoluteFile();
      } else if ("--force".equals(a)) {
        force = true;
      } else if ("--max-segments".equals(a) && i + 1 < args.length) {
        try {
          maxSegments = parseMaxSegments(args[++i]);
        } catch (IllegalArgumentException ex) {
          System.err.println(ex.getMessage());
          printUsage(System.err);
          System.exit(1);
        }
      } else {
        System.err.println("Unknown or incomplete option: " + a);
        printUsage(System.err);
        System.exit(1);
      }
    }
    if (storageRoot == null) {
      System.err.println("--storage is required.");
      printUsage(System.err);
      System.exit(1);
    }
    storageRoot = normalizeStorageRoot(storageRoot);
    validateStorageRoot(storageRoot);

    File workDir = storageRoot;
    if (outputRoot != null) {
      if (outputRoot.equals(storageRoot)) {
        System.err.println("--output must differ from --storage.");
        System.exit(1);
      }
      if (outputRoot.exists()) {
        if (!force) {
          System.err.println("Output exists: " + outputRoot
              + " (use --force to delete first).");
          System.exit(1);
        }
        if (!FileUtil.fullyDelete(outputRoot)) {
          System.err.println("Could not delete: " + outputRoot);
          System.exit(1);
        }
      }
      outputRoot.getParentFile().mkdirs();
      FileUtils.copyDirectory(storageRoot, outputRoot);
      workDir = outputRoot;
    }

    runMerge(workDir, maxSegments);
  }

  /** @return null if flag absent; otherwise N >= 1 */
  static Integer parseMaxSegments(String raw) {
    final int n;
    try {
      n = Integer.parseInt(raw);
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(
          "--max-segments requires an integer >= 1, got: " + raw);
    }
    if (n < 1) {
      throw new IllegalArgumentException(
          "--max-segments requires an integer >= 1, got: " + raw);
    }
    return n;
  }

  private static void runMerge(File workDir, Integer maxSegments) throws Exception {
    String nameDirUri = workDir.toURI().toString();
    LOG.info("Merging metadata under name dir {}", nameDirUri);

    Configuration conf = new HdfsConfiguration();
    conf.set(DFSConfigKeys.DFS_NAMENODE_NAME_DIR_KEY, nameDirUri);
    conf.set(DFSConfigKeys.DFS_NAMENODE_STARTUP_KEY, StartupOption.REGULAR.name());

    String nsId = DFSUtil.getNamenodeNameServiceId(conf);
    String nnId = HAUtil.getNameNodeId(conf, nsId);
    NameNode.initializeGenericKeys(conf, nsId, nnId);

    UserGroupInformation.setConfiguration(conf);
    NameNode.initMetrics(conf, NamenodeRole.NAMENODE);

    File current = new File(workDir, "current");
    int round = 0;
    long lastTxId = -1L;
    while (true) {
      long baseTxId = EditSegmentBatcher.latestImageTxId(current);
      List<EditLogFile> pending = EditSegmentBatcher.listPending(current, baseTxId);
      if (pending.isEmpty()) {
        LOG.info("No pending edit segments after txid {}; done after {} round(s)",
            baseTxId, round);
        lastTxId = baseTxId;
        break;
      }
      int limit = (maxSegments == null) ? pending.size() : maxSegments;
      List<EditLogFile> batch = EditSegmentBatcher.takeBatch(pending, limit);
      round++;
      LOG.info("Merge round {}: applying {} of {} pending segment(s) after txid {}",
          round, batch.size(), pending.size(), baseTxId);
      long newTxId = FsImageMergeEngine.mergeRound(workDir, batch);
      if (newTxId <= baseTxId) {
        throw new IllegalStateException(
            "Merge round " + round + " did not advance checkpoint txid"
                + " (still " + newTxId + " after base " + baseTxId + ")");
      }
      LOG.info("Merge round {} checkpoint txid {}", round, newTxId);
      lastTxId = newTxId;
    }
    LOG.info("Checkpoint complete. Latest txid after save: {}", lastTxId);
    System.out.println("FsImage merge finished successfully for: " + workDir);
  }

  private static boolean hasHelp(String[] args) {
    for (String a : args) {
      if ("-h".equals(a) || "--help".equals(a) || "-help".equals(a)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Accept either the NameNode storage root (directory that contains {@code current})
   * or the {@code current} directory itself (e.g. {@code --storage .} when cwd is
   * {@code .../namenode/current}).
   */
  private static File normalizeStorageRoot(File storageRoot) throws java.io.IOException {
    File abs = storageRoot.getAbsoluteFile();
    if (new File(abs, "current").isDirectory()) {
      return abs.getCanonicalFile();
    }
    if ("current".equals(abs.getName()) && abs.isDirectory()) {
      File parent = abs.getParentFile();
      if (parent != null) {
        File canonicalChild = new File(parent, "current").getCanonicalFile();
        if (canonicalChild.equals(abs.getCanonicalFile())) {
          return parent.getCanonicalFile();
        }
      }
    }
    throw new IllegalArgumentException(
        "Expected NameNode storage root (directory containing \"current\") "
            + "or .../namenode/current; got: " + abs);
  }

  private static void validateStorageRoot(File storageRoot) {
    if (!storageRoot.isDirectory()) {
      throw new IllegalArgumentException("Not a directory: " + storageRoot);
    }
    File current = new File(storageRoot, "current");
    if (!current.isDirectory()) {
      throw new IllegalArgumentException(
          "Expected NameNode storage layout: missing " + current);
    }
  }

  private static void printUsage(PrintStream out) {
    out.println("FsImageMergeTool — offline merge fsimage + edits (NameNode must be stopped).");
    out.println();
    out.println("Usage (class is in hadoop-hdfs-fsimage-merge.jar; prepend to HADOOP_CLASSPATH):");
    out.println("  hadoop org.apache.hadoop.hdfs.server.namenode.FsImageMergeTool \\");
    out.println("    --storage <namenode_storage_root> [--output <dir>] [--force]");
    out.println("    [--max-segments N]");
    out.println();
    out.println("  --storage   NameNode dir on disk (contains \"current\"), or the");
    out.println("              \"current\" directory itself — use '.' if cwd is .../current.");
    out.println("  --output    Optional: copy storage here first, then merge in the copy");
    out.println("              (recommended to keep the original untouched).");
    out.println("  --force     With --output: delete existing output directory first.");
    out.println("  --max-segments N   Optional: checkpoint after replaying at most N edit");
    out.println("                     segment files, then repeat until done (N >= 1).");
    out.println();
    out.println("Example:");
    out.println("  export HADOOP_CLASSPATH=/path/to/hadoop-hdfs-fsimage-merge-*.jar");
    out.println("  cp -a /path/to/namenode /tmp/nn-work && \\");
    out.println("  hadoop org.apache.hadoop.hdfs.server.namenode.FsImageMergeTool \\");
    out.println("    --storage /tmp/nn-work");
  }
}
