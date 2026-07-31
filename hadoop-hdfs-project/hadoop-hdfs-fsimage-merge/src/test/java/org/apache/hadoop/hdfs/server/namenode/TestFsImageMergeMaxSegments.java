package org.apache.hadoop.hdfs.server.namenode;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

import java.io.File;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.commons.io.FileUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSUtil;
import org.apache.hadoop.hdfs.HAUtil;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants.NamenodeRole;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants.StartupOption;
import org.apache.hadoop.hdfs.server.namenode.FileJournalManager.EditLogFile;
import org.apache.hadoop.hdfs.tools.offlineImageViewer.PBImageXmlWriter;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Multi-round {@code maxSegments=1} must match one-shot merge on the local
 * pseudo-cluster namenode fixture when present.
 */
public class TestFsImageMergeMaxSegments {
  private static final File FIXTURE =
      new File("/Users/zwshao/hadoop/run/pseudo-hdfs/namenode");

  @Rule public TemporaryFolder tmp = new TemporaryFolder();

  @Test
  public void maxSegmentsOneMatchesOneShot() throws Exception {
    assumeTrue("pseudo namenode fixture missing",
        new File(FIXTURE, "current").isDirectory());

    File oneShot = tmp.newFolder("oneShot");
    File batched = tmp.newFolder("batched");
    FileUtils.copyDirectory(FIXTURE, oneShot);
    FileUtils.copyDirectory(FIXTURE, batched);

    initNnGlobals(oneShot);
    int oneShotRounds = mergeLoop(oneShot, null);
    assertEquals(1, oneShotRounds);

    initNnGlobals(batched);
    int batchedRounds = mergeLoop(batched, 1);
    assertTrue("expected multiple rounds, got " + batchedRounds, batchedRounds >= 2);

    long oneShotTx = EditSegmentBatcher.latestImageTxId(new File(oneShot, "current"));
    long batchedTx = EditSegmentBatcher.latestImageTxId(new File(batched, "current"));
    assertEquals(oneShotTx, batchedTx);

    Set<String> oneShotPaths = inodeNames(latestImage(new File(oneShot, "current")));
    Set<String> batchedPaths = inodeNames(latestImage(new File(batched, "current")));
    assertEquals(oneShotPaths, batchedPaths);
  }

  /** Same loop as {@link FsImageMergeTool#runMerge}. */
  private static int mergeLoop(File workDir, Integer maxSegments) throws Exception {
    File current = new File(workDir, "current");
    int round = 0;
    while (true) {
      long baseTxId = EditSegmentBatcher.latestImageTxId(current);
      List<EditLogFile> pending = EditSegmentBatcher.listPending(current, baseTxId);
      if (pending.isEmpty()) {
        break;
      }
      int limit = (maxSegments == null) ? pending.size() : maxSegments;
      List<EditLogFile> batch = EditSegmentBatcher.takeBatch(pending, limit);
      round++;
      long newTxId = FsImageMergeEngine.mergeRound(workDir, batch);
      if (newTxId <= baseTxId) {
        throw new IllegalStateException(
            "round " + round + " did not advance txid past " + baseTxId);
      }
    }
    return round;
  }

  private static void initNnGlobals(File workDir) throws Exception {
    Configuration conf = new HdfsConfiguration();
    conf.set(DFSConfigKeys.DFS_NAMENODE_NAME_DIR_KEY, workDir.toURI().toString());
    conf.set(DFSConfigKeys.DFS_NAMENODE_STARTUP_KEY, StartupOption.REGULAR.name());
    String nsId = DFSUtil.getNamenodeNameServiceId(conf);
    String nnId = HAUtil.getNameNodeId(conf, nsId);
    NameNode.initializeGenericKeys(conf, nsId, nnId);
    UserGroupInformation.setConfiguration(conf);
    NameNode.initMetrics(conf, NamenodeRole.NAMENODE);
  }

  private static File latestImage(File current) {
    File best = null;
    long bestTx = -1;
    Pattern p = Pattern.compile("fsimage_(\\d+)");
    for (File f : current.listFiles()) {
      Matcher m = p.matcher(f.getName());
      if (m.matches()) {
        long tx = Long.parseLong(m.group(1));
        if (tx > bestTx) {
          bestTx = tx;
          best = f;
        }
      }
    }
    return best;
  }

  private static Set<String> inodeNames(File image) throws Exception {
    File xml = File.createTempFile("oiv-", ".xml");
    xml.deleteOnExit();
    try (java.io.PrintStream out = new java.io.PrintStream(xml, "UTF-8");
         java.io.RandomAccessFile raf = new java.io.RandomAccessFile(image, "r")) {
      new PBImageXmlWriter(new HdfsConfiguration(), out).visit(raf);
    }
    String body = FileUtils.readFileToString(xml, "UTF-8");
    Set<String> names = new HashSet<String>();
    Matcher m = Pattern.compile("<name>([^<]*)</name>").matcher(body);
    while (m.find()) {
      names.add(m.group(1));
    }
    return names;
  }
}
