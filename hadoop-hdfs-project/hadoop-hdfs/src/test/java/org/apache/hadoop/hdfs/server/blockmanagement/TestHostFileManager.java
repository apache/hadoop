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
package org.apache.hadoop.hdfs.server.blockmanagement;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.protocol.DatanodeAdminProperties;
import org.apache.hadoop.hdfs.protocol.DatanodeID;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo.AdminStates;
import org.apache.hadoop.hdfs.protocol.HdfsConstants;
import org.apache.hadoop.hdfs.server.namenode.FSNamesystem;
import org.apache.hadoop.test.Whitebox;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.Collections;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

public class TestHostFileManager {
  private static InetSocketAddress entry(String e) {
    return HostFileManager.parseEntry("dummy", "dummy", e);
  }

  @Test
  public void testDeduplication() {
    HostSet s = new HostSet();
    // These entries will be de-duped, since they refer to the same IP
    // address + port combo.
    s.add(entry("127.0.0.1:12345"));
    s.add(entry("localhost:12345"));
    assertEquals(1, s.size());
    s.add(entry("127.0.0.1:12345"));
    assertEquals(1, s.size());

    // The following entries should not be de-duped.
    s.add(entry("127.0.0.1:12346"));
    assertEquals(2, s.size());
    s.add(entry("127.0.0.1"));
    assertEquals(3, s.size());
    s.add(entry("127.0.0.10"));
    assertEquals(4, s.size());
  }

  @Test
  public void testCombinedHostsEntryMatchesOtherAddressOfHost() throws IOException {
    InetAddress v4 = InetAddress.getByName("192.0.2.1");
    InetAddress v6 = InetAddress.getByName("2001:db8::1");
    InetAddress unlisted = InetAddress.getByName("2001:db8::2");
    DatanodeAdminProperties listed = new DatanodeAdminProperties();
    listed.setHostName("192.0.2.1");
    listed.setAdminState(AdminStates.DECOMMISSIONED);
    DatanodeAdminProperties normal = new DatanodeAdminProperties();
    normal.setHostName("192.0.2.9");
    CombinedHostFileManager.HostProperties props = new CombinedHostFileManager.HostProperties();
    props.add(v4, listed, Collections.singletonList(v6));
    props.add(InetAddress.getByName("192.0.2.9"), normal, Collections.emptyList());

    // A datanode registering over IPv6 matches the entry listed by its IPv4 address.
    assertEquals(v4, props.entryAddress(new InetSocketAddress(v6, 9866)));
    assertTrue(props.isExcluded(new InetSocketAddress(v6, 9866)));
    assertTrue(props.isIncluded(new InetSocketAddress(v6, 9866)));
    // Addresses of hosts that are not listed still do not match.
    assertEquals(unlisted, props.entryAddress(new InetSocketAddress(unlisted, 9866)));
    assertFalse(props.isIncluded(new InetSocketAddress(unlisted, 9866)));
    assertFalse(props.isExcluded(new InetSocketAddress(unlisted, 9866)));
  }

  @Test
  public void testCombinedHostsAliasWinsOverExplicitEntryOnOtherPort() throws IOException {
    InetAddress v4 = InetAddress.getByName("192.0.2.1");
    InetAddress v6 = InetAddress.getByName("2001:db8::1");
    DatanodeAdminProperties byV4 = new DatanodeAdminProperties();
    byV4.setHostName("192.0.2.1");
    byV4.setPort(9866);
    DatanodeAdminProperties byV6 = new DatanodeAdminProperties();
    byV6.setHostName("2001:db8::1");
    byV6.setPort(9867);
    byV6.setAdminState(AdminStates.DECOMMISSIONED);
    CombinedHostFileManager.HostProperties props = new CombinedHostFileManager.HostProperties();
    props.add(v4, byV4, Collections.singletonList(v6));
    props.add(v6, byV6, Collections.singletonList(v4));

    // The datanode listed by IPv4 on 9866 still matches its entry when it registers over IPv6.
    assertEquals(v4, props.entryAddress(new InetSocketAddress(v6, 9866)));
    assertTrue(props.isIncluded(new InetSocketAddress(v6, 9866)));
    assertFalse(props.isExcluded(new InetSocketAddress(v6, 9866)));
    // The datanode listed by IPv6 on 9867 keeps its explicit entry.
    assertEquals(v6, props.entryAddress(new InetSocketAddress(v6, 9867)));
    assertTrue(props.isExcluded(new InetSocketAddress(v6, 9867)));
    // A port neither entry lists matches nothing.
    assertFalse(props.isIncluded(new InetSocketAddress(v6, 9999)));
  }

  @Test
  public void testCombinedHostsAliasSharedByEntriesOnDifferentPorts() throws IOException {
    InetAddress v4a = InetAddress.getByName("192.0.2.1");
    InetAddress v4b = InetAddress.getByName("192.0.2.2");
    InetAddress v6 = InetAddress.getByName("2001:db8::1");
    DatanodeAdminProperties byV4a = new DatanodeAdminProperties();
    byV4a.setHostName("192.0.2.1");
    byV4a.setPort(9866);
    DatanodeAdminProperties byV4b = new DatanodeAdminProperties();
    byV4b.setHostName("192.0.2.2");
    byV4b.setPort(9867);
    byV4b.setUpgradeDomain("ud2");
    // Both entries list the same IPv6 alias; the match must not depend on their order.
    for (boolean aFirst : new boolean[] {true, false}) {
      CombinedHostFileManager.HostProperties props = new CombinedHostFileManager.HostProperties();
      if (aFirst) {
        props.add(v4a, byV4a, Collections.singletonList(v6));
        props.add(v4b, byV4b, Collections.singletonList(v6));
      } else {
        props.add(v4b, byV4b, Collections.singletonList(v6));
        props.add(v4a, byV4a, Collections.singletonList(v6));
      }
      assertEquals(v4a, props.entryAddress(new InetSocketAddress(v6, 9866)));
      assertEquals(v4b, props.entryAddress(new InetSocketAddress(v6, 9867)));
      assertTrue(props.isIncluded(new InetSocketAddress(v6, 9867)));
      assertEquals("ud2", props.getUpgradeDomain(new InetSocketAddress(v6, 9867)));
      assertFalse(props.isIncluded(new InetSocketAddress(v6, 9999)));
    }
  }

  @Test
  public void testCombinedHostsLoopbackHasNoAliases() throws IOException {
    InetAddress loopback = InetAddress.getByName("127.0.0.1");
    assertEquals(Collections.emptyList(),
        CombinedHostFileManager.otherAddressesOf("127.0.0.1", loopback));
    // localhost often also resolves to ::1, which must not become an alias.
    assertEquals(Collections.emptyList(),
        CombinedHostFileManager.otherAddressesOf("localhost", loopback));
  }

  @Test
  public void testCombinedHostsExplicitEntryWinsOverAlias() throws IOException {
    InetAddress v4 = InetAddress.getByName("192.0.2.1");
    InetAddress v6 = InetAddress.getByName("2001:db8::1");
    DatanodeAdminProperties byV4 = new DatanodeAdminProperties();
    byV4.setHostName("192.0.2.1");
    byV4.setAdminState(AdminStates.DECOMMISSIONED);
    DatanodeAdminProperties byV6 = new DatanodeAdminProperties();
    byV6.setHostName("2001:db8::1");
    CombinedHostFileManager.HostProperties props = new CombinedHostFileManager.HostProperties();
    props.add(v4, byV4, Collections.singletonList(v6));
    props.add(v6, byV6, Collections.singletonList(v4));

    assertEquals(v6, props.entryAddress(new InetSocketAddress(v6, 9866)));
    assertFalse(props.isExcluded(new InetSocketAddress(v6, 9866)));
    assertTrue(props.isExcluded(new InetSocketAddress(v4, 9866)));
  }

  @Test
  public void testRelation() {
    HostSet s = new HostSet();
    s.add(entry("127.0.0.1:123"));
    assertTrue(s.match(entry("127.0.0.1:123")));
    assertFalse(s.match(entry("127.0.0.1:12")));
    assertFalse(s.match(entry("127.0.0.1")));
    assertFalse(s.matchedBy(entry("127.0.0.1:12")));
    assertTrue(s.matchedBy(entry("127.0.0.1")));
    assertTrue(s.matchedBy(entry("127.0.0.1:123")));
    assertFalse(s.match(entry("127.0.0.2")));
    assertFalse(s.match(entry("127.0.0.2:123")));
    assertFalse(s.matchedBy(entry("127.0.0.2")));
    assertFalse(s.matchedBy(entry("127.0.0.2:123")));

    s.add(entry("127.0.0.1"));
    assertTrue(s.match(entry("127.0.0.1:123")));
    assertTrue(s.match(entry("127.0.0.1:12")));
    assertTrue(s.match(entry("127.0.0.1")));
    assertFalse(s.matchedBy(entry("127.0.0.1:12")));
    assertTrue(s.matchedBy(entry("127.0.0.1")));
    assertTrue(s.matchedBy(entry("127.0.0.1:123")));
    assertFalse(s.match(entry("127.0.0.2")));
    assertFalse(s.match(entry("127.0.0.2:123")));
    assertFalse(s.matchedBy(entry("127.0.0.2")));
    assertFalse(s.matchedBy(entry("127.0.0.2:123")));

    s.add(entry("127.0.0.2:123"));
    assertTrue(s.match(entry("127.0.0.1:123")));
    assertTrue(s.match(entry("127.0.0.1:12")));
    assertTrue(s.match(entry("127.0.0.1")));
    assertFalse(s.matchedBy(entry("127.0.0.1:12")));
    assertTrue(s.matchedBy(entry("127.0.0.1")));
    assertTrue(s.matchedBy(entry("127.0.0.1:123")));
    assertFalse(s.match(entry("127.0.0.2")));
    assertTrue(s.match(entry("127.0.0.2:123")));
    assertTrue(s.matchedBy(entry("127.0.0.2")));
    assertTrue(s.matchedBy(entry("127.0.0.2:123")));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testIncludeExcludeLists() throws IOException {
    BlockManager bm = mock(BlockManager.class);
    FSNamesystem fsn = mock(FSNamesystem.class);
    Configuration conf = new Configuration();
    HostFileManager hm = new HostFileManager();
    HostSet includedNodes = new HostSet();
    HostSet excludedNodes = new HostSet();

    includedNodes.add(entry("127.0.0.1:12345"));
    includedNodes.add(entry("localhost:12345"));
    includedNodes.add(entry("127.0.0.1:12345"));
    includedNodes.add(entry("127.0.0.2"));

    excludedNodes.add(entry("127.0.0.1:12346"));
    excludedNodes.add(entry("127.0.30.1:12346"));

    assertEquals(2, includedNodes.size());
    assertEquals(2, excludedNodes.size());

    hm.refresh(includedNodes, excludedNodes);

    DatanodeManager dm = new DatanodeManager(bm, fsn, conf);
    Whitebox.setInternalState(dm, "hostConfigManager", hm);
    Map<String, DatanodeDescriptor> dnMap = (Map<String,
            DatanodeDescriptor>) Whitebox.getInternalState(dm, "datanodeMap");

    // After the de-duplication, there should be only one DN from the included
    // nodes declared as dead.
    assertEquals(2,
        dm.getDatanodeListForReport(HdfsConstants.DatanodeReportType.ALL).size());
    assertEquals(2,
        dm.getDatanodeListForReport(HdfsConstants.DatanodeReportType.DEAD).size());
    dnMap.put("uuid-foo", new DatanodeDescriptor(new DatanodeID("127.0.0.1",
            "localhost", "uuid-foo", 12345, 1020, 1021, 1022)));
    assertEquals(1,
        dm.getDatanodeListForReport(HdfsConstants.DatanodeReportType.DEAD).size());
    dnMap.put("uuid-bar", new DatanodeDescriptor(new DatanodeID("127.0.0.2",
            "127.0.0.2", "uuid-bar", 12345, 1020, 1021, 1022)));
    assertEquals(0,
        dm.getDatanodeListForReport(HdfsConstants.DatanodeReportType.DEAD).size());
    DatanodeDescriptor spam = new DatanodeDescriptor(new DatanodeID("127.0.0" +
            ".3", "127.0.0.3", "uuid-spam", 12345, 1020, 1021, 1022));
    DFSTestUtil.setDatanodeDead(spam);
    includedNodes.add(entry("127.0.0.3:12345"));
    dnMap.put("uuid-spam", spam);
    assertEquals(1,
        dm.getDatanodeListForReport(HdfsConstants.DatanodeReportType.DEAD).size());
    dnMap.remove("uuid-spam");
    assertEquals(1,
        dm.getDatanodeListForReport(HdfsConstants.DatanodeReportType.DEAD).size());
    excludedNodes.add(entry("127.0.0.3"));
    assertEquals(1,
        dm.getDatanodeListForReport(HdfsConstants.DatanodeReportType.DEAD).size());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testReportMatchesDatanodeRegisteredOnAlias() throws IOException {
    InetAddress v4 = InetAddress.getByName("192.0.2.1");
    InetAddress v6 = InetAddress.getByName("2001:db8::1");
    DatanodeAdminProperties listed = new DatanodeAdminProperties();
    listed.setHostName("192.0.2.1");
    CombinedHostFileManager.HostProperties props = new CombinedHostFileManager.HostProperties();
    props.add(v4, listed, Collections.singletonList(v6));
    CombinedHostFileManager hm = new CombinedHostFileManager();
    Whitebox.setInternalState(hm, "hostProperties", props);

    DatanodeManager dm = new DatanodeManager(mock(BlockManager.class), mock(FSNamesystem.class),
        new Configuration());
    Whitebox.setInternalState(dm, "hostConfigManager", hm);
    Map<String, DatanodeDescriptor> dnMap =
        (Map<String, DatanodeDescriptor>) Whitebox.getInternalState(dm, "datanodeMap");
    assertEquals(1, dm.getDatanodeListForReport(HdfsConstants.DatanodeReportType.DEAD).size());

    // The datanode registered over IPv6 is the entry listed by IPv4, not an extra dead node.
    dnMap.put("uuid-v6", new DatanodeDescriptor(new DatanodeID("2001:db8::1", "dn1",
        "uuid-v6", 9866, 1020, 1021, 1022)));
    assertEquals(new InetSocketAddress(v4, 9866),
        hm.getHostsFileAddress(dnMap.get("uuid-v6")));
    assertEquals(0, dm.getDatanodeListForReport(HdfsConstants.DatanodeReportType.DEAD).size());
    assertEquals(1, dm.getDatanodeListForReport(HdfsConstants.DatanodeReportType.ALL).size());
  }
}
