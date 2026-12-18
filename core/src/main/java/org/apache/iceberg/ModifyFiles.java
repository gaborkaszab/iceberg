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

import org.apache.iceberg.expressions.Expression;

/**
 * API for adding, deleting, and modifying data files in a v4+ table.
 *
 * <p>This API accumulates file changes, produces a new {@link Snapshot} of the table, and commits
 * that snapshot as the current.
 */
interface ModifyFiles extends SnapshotUpdate<ModifyFiles> {
  /**
   * Adds a {@link DataFile} to the table.
   *
   * @param file a data file
   * @return this for method chaining
   */
  ModifyFiles addFile(DataFile file);

  /**
   * Deletes a {@link DataFile} from the table, along with its deletion vector and column files.
   *
   * @param file a data file read from this table
   * @return this for method chaining
   */
  ModifyFiles deleteFile(DataFile file);

  /**
   * Sets the deletion vector of an existing data file or of a data file added by this operation.
   *
   * <p>The deletion vector must contain all deleted positions of the data file, including those
   * deleted by its current deletion vector.
   *
   * @param file a data file read from this table or passed to {@link #addFile(DataFile)}
   * @param dv a deletion vector for the data file
   * @return this for method chaining
   */
  ModifyFiles deleteRows(DataFile file, DeletionVector dv);

  /**
   * Adds a column file to a data file that is in the table or added by this operation.
   *
   * @param file a data file read from this table or passed to {@link #addFile(DataFile)}
   * @param columnFile a column file for the data file
   * @return this for method chaining
   */
  ModifyFiles addColumnFile(DataFile file, ColumnFile columnFile);

  /**
   * Sets the snapshot ID used in any reads for this operation.
   *
   * <p>Validations will check changes after this snapshot ID. If the from snapshot is not set, all
   * ancestor snapshots through the table's initial snapshot are validated.
   *
   * @param snapshotId a snapshot ID
   * @return this for method chaining
   */
  ModifyFiles validateFromSnapshot(long snapshotId);

  /**
   * Enables or disables case sensitive expression binding for validations that accept expressions.
   *
   * @param caseSensitive whether expression binding should be case sensitive
   * @return this for method chaining
   */
  ModifyFiles caseSensitive(boolean caseSensitive);

  /**
   * Sets a conflict detection filter used to validate concurrent changes to data files.
   *
   * <p>If not called, a true literal will be used as the conflict detection filter.
   *
   * @param conflictDetectionFilter an expression on rows in the table
   * @return this for method chaining
   */
  ModifyFiles conflictDetectionFilter(Expression conflictDetectionFilter);

  /**
   * Enables validation that rows added or updated concurrently do not conflict with this commit's
   * operation.
   *
   * <p>Rows are added or updated by adding a data file or by adding a column file to a data file.
   * This method should be called when the table is queried to determine which files to modify or
   * add. Calling this method is required to maintain serializable isolation. Otherwise, the
   * isolation level will be snapshot isolation.
   *
   * <p>Validation uses the conflict detection filter passed to {@link
   * #conflictDetectionFilter(Expression)} and applies to operations that happened after the
   * snapshot passed to {@link #validateFromSnapshot(long)}.
   *
   * @return this for method chaining
   */
  ModifyFiles validateNoConflictingDataFiles();

  /**
   * Enables validation that rows deleted concurrently do not conflict with this commit's operation.
   *
   * <p>Rows are deleted by changing the deletion vector of a data file or by deleting a data file.
   * This method should be called for UPDATE and MERGE operations that maintain serializable
   * isolation. Calling this method isn't required for DELETE operations as it is OK to delete a
   * record that is also deleted concurrently.
   *
   * <p>Validation uses the conflict detection filter passed to {@link
   * #conflictDetectionFilter(Expression)} and applies to operations that happened after the
   * snapshot passed to {@link #validateFromSnapshot(long)}.
   *
   * @return this for method chaining
   */
  ModifyFiles validateNoConflictingDeletes();
}
