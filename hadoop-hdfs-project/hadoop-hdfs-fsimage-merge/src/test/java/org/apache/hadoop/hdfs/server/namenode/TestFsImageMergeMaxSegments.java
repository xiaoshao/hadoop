package org.apache.hadoop.hdfs.server.namenode;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.RandomAccessFile;
import java.io.PrintStream;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.commons.io.FileUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.HAUtil;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants.NamenodeRole;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants.StartupOption;
import org.apache.hadoop.hdfs.server.namenode.FileJournalManager.EditLogFile;
import org.apache.hadoop.hdfs.tools.offlineImageViewer.PBImageXmlWriter;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Multi-round max-segments=1 must match one-shot merge on a MiniDFSCluster
 * storage with multiple finalized edit segments.
 */
public class TestFsImageMergeMaxSegments {
  @Rule public TemporaryFolder tmp = new TemporaryFolder();

  private MiniDFSCluster cluster;
  private File nameDir;

  @Before
  public void setUp() throws Exception {
    Configuration conf = new HdfsConfiguration();
    conf.setInt(DFSConfigKeys.DFS_NAMENODE_CHECKPOINT_TXNS_KEY, Integer.MAX_VALUE);
    conf.setLong(DFSConfigKeys.DFS_NAMENODE_CHECKPOINT_PERIOD_KEY, Integer.MAX_VALUE);
    conf.setInt(DFSConfigKeys.DFS_NAMENODE_NUM_EXTRA_EDITS_RETAINED_KEY, Integer.MAX_VALUE);
    conf.setInt(DFSConfigKeys.DFS_NAMENODE_MAX_EXTRA_EDITS_SEGMENTS_RETAINED_KEY,
        Integer.MAX_VALUE);
    cluster = new MiniDFSCluster.Builder(conf).numDataNodes(1).build();
    cluster.waitActive();
    nameDir = new File(cluster.getNameDirs(0).iterator().next().getPath());

    DistributedFileSystem fs = cluster.getFileSystem();
    for (int i = 0; i < 4; i++) {
      fs.mkdirs(new Path("/seg" + i));
      cluster.getNameNode().getRpcServer().rollEditLog();
    }
    fs.mkdirs(new Path("/final"));
    cluster.shutdown(false);
    cluster = null;

    File current = new File(nameDir, "current");
    int finalized = 0;
    for (File f : current.listFiles()) {
      if (f.getName().startsWith("edits_") && !f.getName().contains("inprogress")) {
        finalized++;
      }
    }
    assertTrue("need >= 3 finalized edit segments, got " + finalized, finalized >= 3);
  }

  @After
  public void tearDown() {
    if (cluster != null) {
      cluster.shutdown();
      cluster = null;
    }
  }

  @Test
  public void maxSegmentsOneMatchesOneShot() throws Exception {
    File oneShot = tmp.newFolder("oneShot");
    File batched = tmp.newFolder("batched");
    FileUtils.copyDirectory(nameDir, oneShot);
    FileUtils.copyDirectory(nameDir, batched);

    initNnGlobals(oneShot);
    int oneShotRounds = mergeLoop(oneShot, null);
    assertEquals(1, oneShotRounds);

    initNnGlobals(batched);
    int batchedRounds = mergeLoop(batched, 1);
    assertTrue("expected multiple rounds, got " + batchedRounds, batchedRounds >= 2);

    long oneShotTx = EditSegmentBatcher.latestImageTxId(new File(oneShot, "current"));
    long batchedTx = EditSegmentBatcher.latestImageTxId(new File(batched, "current"));
    assertEquals(oneShotTx, batchedTx);

    Set<String> oneShotNames = inodeNames(latestImage(new File(oneShot, "current")));
    Set<String> batchedNames = inodeNames(latestImage(new File(batched, "current")));
    assertEquals(oneShotNames, batchedNames);

    // Non-writable save must not create a fresh in-progress at checkpoint+1.
    assertFalse(hasInProgressStartingAt(
        new File(oneShot, "current"), oneShotTx + 1));
    assertFalse(hasInProgressStartingAt(
        new File(batched, "current"), batchedTx + 1));
  }

  @Test
  public void listPendingSkipsFullyAppliedInProgress() throws Exception {
    File oneShot = tmp.newFolder("applied");
    FileUtils.copyDirectory(nameDir, oneShot);
    initNnGlobals(oneShot);
    mergeLoop(oneShot, null);
    File current = new File(oneShot, "current");
    long base = EditSegmentBatcher.latestImageTxId(current);
    List<EditLogFile> pending = EditSegmentBatcher.listPending(current, base);
    assertTrue("fully merged storage should have no pending segments, got "
        + pending, pending.isEmpty());
  }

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

  private static boolean hasInProgressStartingAt(File current, long startTxId) {
    String needle = String.format("edits_inprogress_%019d", startTxId);
    File f = new File(current, needle);
    return f.isFile();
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
    try (PrintStream out = new PrintStream(xml, "UTF-8");
         RandomAccessFile raf = new RandomAccessFile(image, "r")) {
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
