package org.apache.hadoop.hdfs.server.namenode;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.hadoop.hdfs.server.namenode.FileJournalManager.EditLogFile;

final class EditSegmentBatcher {
  private EditSegmentBatcher() {}

  static List<EditLogFile> listPending(File currentDir, long baseTxId)
      throws IOException {
    List<EditLogFile> all = FileJournalManager.matchEditLogs(currentDir);
    Collections.sort(all, EditLogFile.COMPARE_BY_START_TXID);
    List<EditLogFile> pending = new ArrayList<>();
    for (EditLogFile elf : all) {
      if (elf.getLastTxId() != org.apache.hadoop.hdfs.server.common
              .HdfsServerConstants.INVALID_TXID
          && elf.getLastTxId() <= baseTxId) {
        continue; // fully covered by image
      }
      if (elf.getFirstTxId() > baseTxId
          || (elf.getFirstTxId() <= baseTxId + 1
              && (elf.isInProgress() || elf.getLastTxId() > baseTxId))) {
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
