/**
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

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import org.apache.hadoop.fs.XAttr;
import org.apache.hadoop.hdfs.XAttrHelper;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncContract;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterFilePolicy;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Header compatibility alone cannot authorize new profile semantics in image/edits. */
public class TestDatacenterProfileFormatAdmission {
  private DatacenterFilePolicy synchronous() throws IOException {
    return DatacenterFilePolicy.synchronous("dc1", 1, Collections.singletonList("dc2"));
  }

  private List<XAttr> profile(byte[] bytes) {
    return Collections.singletonList(
        XAttrHelper.buildXAttr(DatacenterFilePolicy.XATTR_NAME, bytes));
  }

  @Test
  public void testKnownHeaderCannotSmuggleAsyncOrMalformedValue() throws Exception {
    byte[] async = DatacenterAsyncContract.create(synchronous(), 1,
        DatacenterAsyncContract.Strategy.CONFIRMED_PREFIX, 0, 0, false).toBytes();
    DatacenterAsyncContract.fromBytes(async); // Preparatory codec understands it.
    assertThrows(IOException.class, () -> DatacenterProfileLayout.requireSupported(
        profile(async), NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION));
    for (byte[] invalid : new byte[][]{null, new byte[0], new byte[]{1}}) {
      assertThrows(IOException.class, () -> DatacenterProfileLayout.requireSupported(
          profile(invalid), NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION));
    }
  }

  @Test
  public void testSynchronousValueAndOrdinaryAttributesRemainSupported() throws Exception {
    byte[] current = synchronous().toBytes();
    DatacenterProfileLayout.requireSupported(profile(current), -68);
    DatacenterProfileLayout.requireSupported(profile(current), -70);
    assertThrows(IOException.class, () -> DatacenterProfileLayout.requireSupported(
        profile(current), -67));
    DatacenterProfileLayout.requireSupported(Collections.singletonList(
        XAttrHelper.buildXAttr("user.hdfs.multidc.file.policy", new byte[]{1})), -67);
    DatacenterProfileLayout.requireSupported(null, -67);
  }

  @Test
  public void testRemovalNamesAreDistinctFromMissingPersistedValues() throws Exception {
    List<XAttr> tombstone = profile(null);
    DatacenterProfileLayout.requireSupportedRemovals(tombstone, -68);
    assertThrows(IOException.class, () -> DatacenterProfileLayout.requireSupported(tombstone, -68));
    assertThrows(IOException.class,
        () -> DatacenterProfileLayout.requireSupportedRemovals(tombstone, -67));
  }
}
