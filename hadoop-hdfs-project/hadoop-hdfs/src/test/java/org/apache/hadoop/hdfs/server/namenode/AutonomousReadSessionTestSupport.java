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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.apache.commons.lang3.reflect.FieldUtils;
import java.lang.reflect.InvocationTargetException;
import static org.mockito.Mockito.mock;

/** Read-only test bridge: actual node monitor state, without injected isolation/proofs. */
public final class AutonomousReadSessionTestSupport {
  private AutonomousReadSessionTestSupport() {
  }

  /** Delays real active results after their quorum confirmation; never invents proof. */
  public static final class BoundaryGate implements AutoCloseable {
    private final AtomicBoolean hold = new AtomicBoolean(true);
    private final CountDownLatch entered = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
    private Runnable restore;

    public boolean await() throws InterruptedException {
      return entered.await(5, TimeUnit.SECONDS);
    }

    @Override
    public void close() {
      hold.set(false);
      release.countDown();
      if (restore != null) {
        restore.run();
        restore = null;
      }
    }
  }

  public static BoundaryGate holdBoundaryResponses(NameNode active) throws Exception {
    BoundaryGate gate = new BoundaryGate();
    FSNamesystem original = active.getNamesystem();
    // Configure before publishing: live spy stubbing races background NN calls.
    FSNamesystem delegate = mock(FSNamesystem.class, call -> {
      Object result;
      try {
        result = call.getMethod().invoke(original, call.getArguments());
      } catch (InvocationTargetException failure) {
        throw failure.getCause();
      }
      if (call.getMethod().getName().equals("getAutonomousReadBoundary") && gate.hold.get()) {
        gate.entered.countDown();
        if (!gate.release.await(10, TimeUnit.SECONDS)) {
          throw new java.io.IOException("Test boundary response hold expired");
        }
      }
      return result;
    });
    FieldUtils.writeDeclaredField(active.getRpcServer(), "namesystem", delegate, true);
    gate.restore = () -> {
      try {
        FieldUtils.writeDeclaredField(active.getRpcServer(), "namesystem", original, true);
      } catch (IllegalAccessException failure) {
        throw new IllegalStateException(failure);
      }
    };
    return gate;
  }

  public static boolean atConfirmedCut(FSNamesystem namesystem, long minimum) {
    namesystem.readLock(RwLockMode.GLOBAL);
    try {
      AutonomousReadView view = namesystem.getAutonomousReadNodeService().getCurrentView();
      if (view == null || namesystem.getFSImage().getLastAppliedTxId() < minimum) {
        return false;
      }
      return view.hasConfirmedCut(namesystem.getFSImage().getLastAppliedTxId(), minimum);
    } finally {
      namesystem.readUnlock(RwLockMode.GLOBAL, "testConfirmedCut");
    }
  }

  public static boolean prepared(FSNamesystem namesystem, long minimum) {
    AutonomousReadNodeService node = namesystem.getAutonomousReadNodeService();
    return node.getKnownMinimumTxId() >= minimum && node.getKnownEpoch() > 0;
  }

  public static boolean isolated(FSNamesystem namesystem) {
    AutonomousReadView view = namesystem.getAutonomousReadNodeService().getCurrentView();
    return view != null && view.isCurrent()
        && view.getIsolationController().snapshot().getIsolation()
        == AutonomousReadAdmission.Isolation.ADMITTED;
  }
}
