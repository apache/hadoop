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
package org.apache.hadoop.fs.viewfs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FilterFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Concurrency of {@link ViewFileSystem.InnerCache} once the child filesystem
 * creation happens outside the map.
 *
 * <p>The first test pins the lock order: while one thread is blocked inside
 * the creation call, the teardown path of {@code FileSystem.CACHE} must still
 * be able to complete. Without the fix the creating thread waits for the CACHE
 * monitor while the teardown thread waits for the lock held during creation,
 * which is an ABBA cycle.
 *
 * <p>The second test pins the publication race: two concurrent misses both
 * create an instance, one is published and the other must be closed.
 *
 * <p>Note when verifying the first test against unfixed code: the deadlocked
 * pair keeps the process wide CACHE monitor forever, so that test must run in
 * a JVM of its own in that case.
 */
public class TestViewFileSystemInnerCacheConcurrency {

  private static final String MOUNT = "viewfs://innercacheprobe";

  private static volatile FsGetter injected;

  @AfterEach
  public void tearDown() {
    injected = null;
  }

  /** Holds the next creation call until the test releases it. */
  static final class BlockingGetter extends FsGetter {
    private final AtomicBoolean armed = new AtomicBoolean(false);
    private final CountDownLatch entered = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);

    @Override
    public FileSystem getNewInstance(URI uri, Configuration conf)
        throws IOException {
      if (armed.get()) {
        entered.countDown();
        try {
          release.await(60, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IOException("interrupted while creating", e);
        }
      }
      return super.getNewInstance(uri, conf);
    }
  }

  /** Created through fs.viewfs.impl so that the getter can be injected. */
  public static final class InjectedVfs extends ViewFileSystem {
    public InjectedVfs() throws IOException {
      super();
    }

    public InjectedVfs(Configuration conf) throws IOException {
      super(conf);
    }

    @Override
    protected FsGetter fsGetter() {
      FsGetter g = injected;
      return g != null ? g : super.fsGetter();
    }
  }

  /**
   * The teardown path must not wait for a lock held during creation.
   */
  @Test
  @Timeout(120)
  public void testCloseAllDoesNotBlockOnConcurrentCreate() throws Exception {
    BlockingGetter getter = new BlockingGetter();
    injected = getter;
    Configuration conf = new Configuration();
    conf.setBoolean(Constants.CONFIG_VIEWFS_ENABLE_INNER_CACHE, true);
    conf.set("fs.viewfs.impl", InjectedVfs.class.getName());
    conf.set("fs.defaultFS", MOUNT);
    conf.set("fs.viewfs.mounttable.innercacheprobe.link./slow",
        new File(System.getProperty("java.io.tmpdir")).toURI().toString());

    final FileSystem vfs = FileSystem.get(URI.create(MOUNT), conf);
    assertTrue(vfs instanceof InjectedVfs,
        "expected an InjectedVfs instance");
    getter.armed.set(true);

    Thread creator = new Thread(() -> {
      try {
        vfs.getFileStatus(new Path("/slow/never-touched"));
      } catch (Throwable ignored) {
        // The outcome of the lookup does not matter, only that it returns.
      }
    }, "innercache-creator");
    creator.setDaemon(true);
    creator.start();

    final CountDownLatch closedAll = new CountDownLatch(1);
    try {
      assertTrue(getter.entered.await(30, TimeUnit.SECONDS),
          "creator did not enter getNewInstance");

      Thread closer = new Thread(() -> {
        try {
          FileSystem.closeAllForUGI(UserGroupInformation.getCurrentUser());
        } catch (Throwable ignored) {
          // A close failure does not change the conclusion of this test.
        } finally {
          closedAll.countDown();
        }
      }, "innercache-closer");
      closer.setDaemon(true);
      closer.start();

      assertTrue(closedAll.await(20, TimeUnit.SECONDS),
          "Cache.closeAll blocked while a creation was in flight");
    } finally {
      getter.release.countDown();
      creator.join(TimeUnit.SECONDS.toMillis(5));
    }
  }

  /** Wraps a filesystem and counts close calls. */
  static final class TrackingFs extends FilterFileSystem {
    private final AtomicInteger closes = new AtomicInteger();

    TrackingFs(FileSystem inner) {
      super(inner);
    }

    @Override
    public void close() throws IOException {
      closes.incrementAndGet();
    }

    int getCloses() {
      return closes.get();
    }
  }

  /** Makes two concurrent misses finish their creation before either publishes. */
  static final class BarrierGetter extends FsGetter {
    private final CyclicBarrier barrier = new CyclicBarrier(2);
    private final AtomicBoolean barrierEnabled = new AtomicBoolean(true);
    private final List<TrackingFs> created =
        Collections.synchronizedList(new ArrayList<TrackingFs>());

    @Override
    public FileSystem getNewInstance(URI uri, Configuration conf)
        throws IOException {
      TrackingFs fs = new TrackingFs(FileSystem.getLocal(conf));
      created.add(fs);
      if (barrierEnabled.get()) {
        try {
          barrier.await(30, TimeUnit.SECONDS);
        } catch (Exception e) {
          throw new IOException("barrier broken", e);
        }
      }
      return fs;
    }

    void disableBarrier() {
      barrierEnabled.set(false);
    }
  }

  /**
   * Two concurrent misses must end up with one published instance and one
   * closed instance, and later lookups must reuse the published one.
   */
  @Test
  @Timeout(120)
  public void testConcurrentMissKeepsOneInstanceAndClosesTheOther()
      throws Exception {
    BarrierGetter getter = new BarrierGetter();
    final ViewFileSystem.InnerCache cache =
        new ViewFileSystem.InnerCache(getter);
    final URI target = URI.create("file://innercachebarrier/");
    final Configuration conf = new Configuration();
    final FileSystem[] got = new FileSystem[2];
    final AtomicReference<Throwable> failure = new AtomicReference<>();

    Thread[] threads = new Thread[2];
    for (int i = 0; i < 2; i++) {
      final int idx = i;
      threads[i] = new Thread(() -> {
        try {
          got[idx] = cache.get(target, conf);
        } catch (Throwable t) {
          failure.set(t);
        }
      }, "innercache-get-" + i);
      threads[i].setDaemon(true);
      threads[i].start();
    }
    for (Thread t : threads) {
      t.join(TimeUnit.SECONDS.toMillis(30));
    }
    if (failure.get() != null) {
      throw new AssertionError("InnerCache.get failed", failure.get());
    }
    // Later lookups in this test create new instances on their own, so the
    // barrier that pairs the two concurrent misses must be disabled first.
    getter.disableBarrier();

    assertEquals(2, getter.created.size(),
        "both threads should have created an instance");
    assertSame(got[1], got[0],
        "concurrent misses must return the same instance");

    TrackingFs winner = null;
    int closed = 0;
    for (TrackingFs fs : getter.created) {
      if (fs.getCloses() > 0) {
        closed++;
      } else {
        winner = fs;
      }
    }
    assertEquals(1, closed,
        "the redundant instance must be closed exactly once");
    assertSame(winner, got[0],
        "the instance kept in the cache must be the one returned");

    assertSame(got[0], cache.get(target, conf),
        "a cache hit must not create a new instance");
    assertEquals(2, getter.created.size(),
        "a cache hit must not create a new instance");

    cache.closeAll();
    assertEquals(1, winner.getCloses(),
        "closeAll must close the published instance");
    cache.clear();
    assertNotSame(got[0], cache.get(target, conf),
        "after closeAll and clear a new instance must be created");
    assertEquals(3, getter.created.size(),
        "a third instance is expected");
  }
}
