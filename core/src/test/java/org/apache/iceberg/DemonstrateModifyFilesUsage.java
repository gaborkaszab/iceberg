/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg;

import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;

import java.util.Set;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.junit.jupiter.api.Test;

/** Demonstrates how {@link ModifyFiles} is used for common v4 write patterns. */
class DemonstrateModifyFilesUsage {
  // stands in for a file read from the table, such as FileScanTask.file()
  private static final DataFile EXISTING = TestBase.FILE_A;
  private static final DataFile NEW_FILE = TestBase.FILE_B;

  private static final DeletionVector DV =
      DeletionVectorStruct.builder()
          .location("/path/to/deletes.puffin")
          .offset(4L)
          .sizeInBytes(40L)
          .cardinality(1L)
          .build();

  private static final ColumnFile ID_COLUMN =
      new ColumnFileStruct("/path/to/col-id.parquet", Set.of(1), FileFormat.PARQUET, 10L, null);
  private static final ColumnFile DATA_COLUMN =
      new ColumnFileStruct("/path/to/col-data.parquet", Set.of(2), FileFormat.PARQUET, 10L, null);

  private final ModifyFiles modify = mock(ModifyFiles.class, RETURNS_SELF);

  @Test
  void bornWithDV() {
    modify.addFile(NEW_FILE).deleteRows(NEW_FILE, DV).commit();
  }

  @Test
  void bornWithColumnFiles() {
    modify
        .addFile(NEW_FILE)
        .addColumnFile(NEW_FILE, ID_COLUMN)
        .addColumnFile(NEW_FILE, DATA_COLUMN)
        .commit();
  }

  @Test
  void addColumnFileAndDVTogether() {
    // both changes to the existing file are committed as a single MODIFIED entry
    modify.deleteRows(EXISTING, DV).addColumnFile(EXISTING, DATA_COLUMN).commit();
  }

  @Test
  void mergeOnReadUpdateWithSerializableIsolation() {
    long readSnapshotId = 1L;
    Expression filter = Expressions.equal("data", "a");

    // the DV holds the positions deleted by its previous DV as well as the updated rows
    modify
        .validateFromSnapshot(readSnapshotId)
        .conflictDetectionFilter(filter)
        .validateNoConflictingDataFiles()
        .validateNoConflictingDeletes()
        .deleteRows(EXISTING, DV)
        .addFile(NEW_FILE)
        .commit();
  }

  @Test
  void copyOnWriteDelete() {
    // removes the existing file with its DV and column files, then adds the surviving rows
    modify.deleteFile(EXISTING).addFile(NEW_FILE).commit();
  }
}
