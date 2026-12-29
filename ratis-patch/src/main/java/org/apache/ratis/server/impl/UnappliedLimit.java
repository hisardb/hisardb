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
/*
 * Added by the HisarDB project (M1-66); not part of Apache Ratis. See ratis-patch/README.md.
 */
package org.apache.ratis.server.impl;

/**
 * A state machine that limits the entries that a follower's log holds beyond what is applied. The log keeps a record in
 * memory for each of them, and none can be removed.
 */
public interface UnappliedLimit {
  /**
   * Whether this server's log takes more entries now. Only entries that this server knows to be committed may count: it
   * can apply those without anybody else. A limit on others can stop a group for good, because a new leader commits the
   * entries of older terms only once a majority took an entry of its own.
   */
  boolean takesEntries(long committed);
}
