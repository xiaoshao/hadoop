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
import java.io.IOException;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSUtil;
import org.apache.hadoop.hdfs.HAUtil;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants.StartupOption;
import org.apache.hadoop.hdfs.server.common.Storage.StorageDirectory;
import org.apache.hadoop.hdfs.server.common.Storage.StorageState;
import org.apache.hadoop.hdfs.server.namenode.FSImageStorageInspector.FSImageFile;
import org.apache.hadoop.hdfs.server.namenode.FileJournalManager.EditLogFile;
import org.apache.hadoop.hdfs.server.namenode.NNStorage.NameNodeFile;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One non-writable checkpoint round: load latest fsimage, apply exactly the
 * given edit-segment batch, {@link FSImage#saveNamespace} without opening an
 * edit segment, then write {@code seen_txid} to the checkpoint txid.
 */
final class FsImageMergeEngine {
  private static final Logger LOG = LoggerFactory.getLogger(FsImageMergeEngine.class);

  private FsImageMergeEngine() {}

  /**
   * Load latest fsimage under workDir, apply exactly {@code batch} edit segments,
   * saveNamespace without opening an edit segment, write seen_txid = checkpoint txid.
   * @return checkpoint txid
   */
  static long mergeRound(File workDir, List<EditLogFile> batch) throws IOException {
    if (batch == null || batch.isEmpty()) {
      long imageTxId = EditSegmentBatcher.latestImageTxId(new File(workDir, "current"));
      LOG.info("Empty edit batch; no-op at image txid {}", imageTxId);
      return imageTxId;
    }

    String nameDirUri = workDir.toURI().toString();
    Configuration conf = new HdfsConfiguration();
    conf.set(DFSConfigKeys.DFS_NAMENODE_NAME_DIR_KEY, nameDirUri);
    conf.set(DFSConfigKeys.DFS_NAMENODE_STARTUP_KEY, StartupOption.REGULAR.name());
    String nsId = DFSUtil.getNamenodeNameServiceId(conf);
    String nnId = HAUtil.getNameNodeId(conf, nsId);
    NameNode.initializeGenericKeys(conf, nsId, nnId);

    FSImage fsImage = new FSImage(conf,
        FSNamesystem.getNamespaceDirs(conf),
        FSNamesystem.getNamespaceEditsDirs(conf));
    FSNamesystem fsn = new FSNamesystem(conf, fsImage, false);
    try {
      loadLatestImageOnly(fsImage, fsn);

      // Journal managers for purge/save; do NOT recoverUnclosedStreams (would
      // rename edits_inprogress_*) and do NOT openEditLogForWrite.
      fsImage.getEditLog().initJournalsForWrite();
      if (fsImage.getEditLog().isSegmentOpen()) {
        throw new IOException(
            "Edit log unexpectedly open for write before loadEdits");
      }

      long imageTxId = fsImage.getLastAppliedTxId();
      long fromTxId = imageTxId + 1;
      List<EditLogInputStream> streams = new ArrayList<EditLogInputStream>();
      FileJournalManager.addStreamsToCollectionFromFiles(
          batch, streams, fromTxId, Long.MAX_VALUE, true);
      if (streams.isEmpty()) {
        throw new IOException(
            "No readable edit streams from batch of " + batch.size()
                + " segment(s) after image txid " + imageTxId);
      }
      EditLogInputStream first = streams.get(0);
      if (first.getFirstTxId() > fromTxId) {
        throw new IOException(
            "Gap in edit log: expected first stream at txid " + fromTxId
                + " but got " + first.getFirstTxId()
                + " (" + first.getName() + ")");
      }

      LOG.info("Applying {} edit stream(s) after image txid {}",
          streams.size(), imageTxId);
      // Keep imageLoaded=false through edit replay (NN startup semantics for
      // quota / path-limit checks). Mark complete only after edits.
      fsImage.loadEdits(streams, fsn);
      fsn.getFSDirectory().createReservedStatuses(fsn.getCTime());
      fsn.imageLoadComplete();
      fsImage.getEditLog().setNextTxId(fsImage.getLastAppliedTxId() + 1);

      if (fsImage.getEditLog().isSegmentOpen()) {
        throw new IOException(
            "Edit log must not be segment-open before non-writable saveNamespace");
      }
      fsImage.saveNamespace(fsn);

      long checkpointTxId = fsImage.getCorrectLastAppliedOrWrittenTxId();
      fsImage.getStorage().writeTransactionIdFileToStorage(checkpointTxId);
      LOG.info("Checkpoint complete at txid {}", checkpointTxId);
      return checkpointTxId;
    } finally {
      fsn.close();
    }
  }

  /**
   * Recover storage and load the latest fsimage only — no edit stream selection.
   * Mirrors the image half of {@link FSImage#loadFSImage}.
   */
  private static void loadLatestImageOnly(FSImage fsImage, FSNamesystem fsn)
      throws IOException {
    StartupOption startOpt = StartupOption.REGULAR;
    Map<StorageDirectory, StorageState> dataDirStates =
        new HashMap<StorageDirectory, StorageState>();
    boolean isFormatted = FSImage.recoverStorageDirs(
        startOpt, fsImage.getStorage(), dataDirStates);
    if (!isFormatted) {
      throw new IOException("NameNode is not formatted.");
    }

    EnumSet<NameNodeFile> nnfs =
        EnumSet.of(NameNodeFile.IMAGE, NameNodeFile.IMAGE_ROLLBACK);
    FSImageStorageInspector inspector =
        fsImage.getStorage().readAndInspectDirs(nnfs, startOpt);
    List<FSImageFile> imageFiles = inspector.getLatestImages();

    FSImageFile imageFile = null;
    for (int i = 0; i < imageFiles.size(); i++) {
      try {
        imageFile = imageFiles.get(i);
        fsImage.loadFSImageFile(fsn, null, imageFile, startOpt);
        break;
      } catch (IllegalReservedPathException ie) {
        throw new IOException("Failed to load image from " + imageFile, ie);
      } catch (Exception e) {
        LOG.error("Failed to load image from " + imageFile, e);
        fsn.clear();
        imageFile = null;
      }
    }
    if (imageFile == null) {
      throw new IOException(
          "Failed to load FSImage file, see error(s) above for more info.");
    }
  }
}
