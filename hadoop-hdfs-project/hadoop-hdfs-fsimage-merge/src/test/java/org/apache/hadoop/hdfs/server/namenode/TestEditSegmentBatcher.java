package org.apache.hadoop.hdfs.server.namenode;

import static org.junit.Assert.*;
import java.io.File;
import java.util.List;
import org.apache.hadoop.hdfs.server.namenode.FileJournalManager.EditLogFile;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class TestEditSegmentBatcher {
  @Rule public TemporaryFolder tmp = new TemporaryFolder();

  private static void touch(File dir, String name) throws Exception {
    assertTrue(new File(dir, name).createNewFile());
  }

  @Test
  public void listPendingSkipsSegmentsFullyAtOrBeforeBase() throws Exception {
    File cur = tmp.newFolder("current");
    touch(cur, "edits_0000000000000000001-0000000000000000010");
    touch(cur, "edits_0000000000000000011-0000000000000000020");
    touch(cur, "edits_0000000000000000021-0000000000000000030");
    List<EditLogFile> pending = EditSegmentBatcher.listPending(cur, 20);
    assertEquals(1, pending.size());
    assertEquals(21L, pending.get(0).getFirstTxId());
  }

  @Test
  public void takeBatchRespectsMaxSegments() throws Exception {
    File cur = tmp.newFolder("current");
    touch(cur, "edits_0000000000000000001-0000000000000000010");
    touch(cur, "edits_0000000000000000011-0000000000000000020");
    touch(cur, "edits_0000000000000000021-0000000000000000030");
    List<EditLogFile> pending = EditSegmentBatcher.listPending(cur, 0);
    List<EditLogFile> batch = EditSegmentBatcher.takeBatch(pending, 2);
    assertEquals(2, batch.size());
    assertEquals(1L, batch.get(0).getFirstTxId());
    assertEquals(11L, batch.get(1).getFirstTxId());
  }

  @Test
  public void inProgressMustBeLast() throws Exception {
    File cur = tmp.newFolder("current");
    touch(cur, "edits_inprogress_0000000000000000011");
    touch(cur, "edits_0000000000000000021-0000000000000000030");
    try {
      EditSegmentBatcher.listPending(cur, 10);
      fail("expected IOException");
    } catch (java.io.IOException expected) {
      // ok
    }
  }

  @Test
  public void latestImageTxIdTakesMaxIncludingRollback() throws Exception {
    File cur = tmp.newFolder("current");
    touch(cur, "fsimage_0000000000000000000");
    touch(cur, "fsimage_0000000000000000100.md5"); // must not match
    touch(cur, "fsimage_0000000000000000050");
    touch(cur, "fsimage_rollback_0000000000000000075");
    assertEquals(75L, EditSegmentBatcher.latestImageTxId(cur));
  }
}
