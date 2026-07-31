package org.apache.hadoop.hdfs.server.namenode;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.hadoop.hdfs.server.namenode.FileJournalManager.EditLogFile;

final class EditSegmentBatcher {
  private static final Pattern IMAGE_TXID =
      Pattern.compile("fsimage_(\\d+)");
  private static final Pattern IMAGE_ROLLBACK_TXID =
      Pattern.compile("fsimage_rollback_(\\d+)");

  private EditSegmentBatcher() {}

  /**
   * Highest checkpoint txid among {@code fsimage_*} / {@code fsimage_rollback_*}
   * in {@code currentDir} (same naming idea as the NN storage inspector).
   */
  static long latestImageTxId(File currentDir) throws IOException {
    File[] files = currentDir.listFiles();
    if (files == null) {
      throw new IOException("Cannot list " + currentDir);
    }
    long max = -1L;
    for (File f : files) {
      String name = f.getName();
      Matcher m = IMAGE_TXID.matcher(name);
      if (!m.matches()) {
        m = IMAGE_ROLLBACK_TXID.matcher(name);
      }
      if (m.matches()) {
        max = Math.max(max, Long.parseLong(m.group(1)));
      }
    }
    if (max < 0) {
      throw new IOException("No fsimage_* found in " + currentDir);
    }
    return max;
  }

  static List<EditLogFile> listPending(File currentDir, long baseTxId)
      throws IOException {
    List<EditLogFile> all = FileJournalManager.matchEditLogs(currentDir);
    Collections.sort(all, EditLogFile.COMPARE_BY_START_TXID);
    List<EditLogFile> pending = new ArrayList<>();
    for (EditLogFile elf : all) {
      if (elf.isInProgress()) {
        // Resolve lastTxId so a fully-applied trailing in-progress is not
        // treated as pending forever (would infinite-loop multi-round merge).
        try {
          elf.scanLog(Long.MAX_VALUE, true);
        } catch (IOException e) {
          throw new IOException(
              "Failed to scan in-progress edit segment " + elf.getFile(), e);
        }
      }
      long last = elf.getLastTxId();
      if (last != org.apache.hadoop.hdfs.server.common
              .HdfsServerConstants.INVALID_TXID
          && last <= baseTxId) {
        continue; // fully covered by image
      }
      if (elf.getFirstTxId() > baseTxId
          || (elf.getFirstTxId() <= baseTxId + 1 && last > baseTxId)
          || (elf.getFirstTxId() == baseTxId + 1
              && last == org.apache.hadoop.hdfs.server.common
                  .HdfsServerConstants.INVALID_TXID)) {
        pending.add(elf);
      }
    }
    for (int i = 0; i < pending.size(); i++) {
      if (pending.get(i).isInProgress() && i != pending.size() - 1) {
        throw new IOException(
            "in-progress edit segment must be last pending segment: "
                + pending.get(i).getFile());
      }
    }
    // Contiguity from baseTxId+1 is enforced by the engine when opening streams
    return pending;
  }

  static List<EditLogFile> takeBatch(List<EditLogFile> pending, int maxSegments) {
    if (maxSegments < 1) {
      throw new IllegalArgumentException("maxSegments must be >= 1");
    }
    if (pending.size() <= maxSegments) {
      return new ArrayList<>(pending);
    }
    return new ArrayList<>(pending.subList(0, maxSegments));
  }
}
