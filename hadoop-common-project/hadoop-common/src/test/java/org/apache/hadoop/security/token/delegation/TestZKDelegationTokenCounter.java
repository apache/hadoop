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

package org.apache.hadoop.security.token.delegation;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.recipes.shared.SharedCount;
import org.apache.curator.retry.RetryOneTime;
import org.apache.hadoop.ha.ClientBaseWithFixes;
import org.apache.zookeeper.data.Stat;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Tests the versioned counter used by ZKDelegationTokenSecretManager. */
public class TestZKDelegationTokenCounter extends ClientBaseWithFixes {
  @Test
  public void testZnodeVersionRollover() throws Exception {
    String path = "/counter";
    try (CuratorFramework client = CuratorFrameworkFactory.newClient(
        hostPort, new RetryOneTime(1000));
         SharedCount counter = new SharedCount(client, path, 0)) {
      client.start();
      byte[] zero = new byte[Integer.BYTES];
      Stat stat = new Stat();
      client.create().storingStatIn(stat).forPath(path, zero);
      // Seed the data version on the server before Curator reads it.
      getServer(serverFactory).getZKDatabase().getDataTree().setData(
          path, zero, Integer.MAX_VALUE, stat.getMzxid(), stat.getMtime());
      counter.start();
      assertEquals(Integer.MAX_VALUE, counter.getVersionedValue().getVersion());

      assertTrue(counter.trySetCount(counter.getVersionedValue(), 1));
      assertTrue(counter.trySetCount(counter.getVersionedValue(), 2));
      assertEquals(2, counter.getCount());
      assertEquals(Integer.MIN_VALUE + 1, client.checkExists().forPath(path).getVersion());
    }
  }
}
