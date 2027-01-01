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
package org.apache.hadoop.mapreduce.util;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.mapreduce.MRJobConfig;
import org.junit.jupiter.api.Test;

import static org.apache.hadoop.mapreduce.util.MRJobConfUtil.REDACTION_REPLACEMENT_VAL;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Tests for {@link MRJobConfUtil#redact(Configuration)}.
 */
public class TestMRJobConfUtil {

  @Test
  public void testRedactExplicitlyListedProperties() {
    Configuration conf = new Configuration();
    conf.set("my.custom.thing", "hidden");
    conf.set("another.thing", "also hidden");
    conf.set("plain.thing", "visible");
    conf.set(MRJobConfig.MR_JOB_REDACTED_PROPERTIES,
        "my.custom.thing, another.thing");

    MRJobConfUtil.redact(conf);

    assertEquals(REDACTION_REPLACEMENT_VAL, conf.get("my.custom.thing"));
    assertEquals(REDACTION_REPLACEMENT_VAL, conf.get("another.thing"));
    assertEquals("visible", conf.get("plain.thing"));
  }

  @Test
  public void testRedactSensitiveConfigKeysByDefault() {
    Configuration conf = new Configuration();
    conf.set("fs.s3a.secret.key", "s3secret");
    conf.set("fs.s3a.bucket.my-bucket.secret.key", "bucketsecret");
    conf.set("fs.s3a.bucket.my-bucket.session.token", "token");
    conf.set("fs.s3a.bucket.my-bucket.access.key", "AKIA");
    conf.set("fs.azure.account.key.myaccount.blob.core.windows.net", "azkey");
    conf.set("ssl.server.keystore.password", "pw");
    conf.set("mapreduce.job.name", "my job");

    MRJobConfUtil.redact(conf);

    assertEquals(REDACTION_REPLACEMENT_VAL, conf.get("fs.s3a.secret.key"));
    assertEquals(REDACTION_REPLACEMENT_VAL,
        conf.get("fs.s3a.bucket.my-bucket.secret.key"));
    assertEquals(REDACTION_REPLACEMENT_VAL,
        conf.get("fs.s3a.bucket.my-bucket.session.token"));
    assertEquals(REDACTION_REPLACEMENT_VAL,
        conf.get("fs.azure.account.key.myaccount.blob.core.windows.net"));
    assertEquals(REDACTION_REPLACEMENT_VAL,
        conf.get("ssl.server.keystore.password"));
    assertEquals("AKIA", conf.get("fs.s3a.bucket.my-bucket.access.key"));
    assertEquals("my job", conf.get("mapreduce.job.name"));
  }

  @Test
  public void testRedactCustomSensitiveConfigKeys() {
    Configuration conf = new Configuration();
    conf.set(CommonConfigurationKeysPublic.HADOOP_SECURITY_SENSITIVE_CONFIG_KEYS,
        "^my\\.app\\..*\\.token$");
    conf.set("my.app.foo.token", "tok");
    conf.set("my.app.foo.endpoint", "https://example.com");
    conf.set("fs.s3a.secret.key", "no longer in the list");

    MRJobConfUtil.redact(conf);

    assertEquals(REDACTION_REPLACEMENT_VAL, conf.get("my.app.foo.token"));
    assertEquals("https://example.com", conf.get("my.app.foo.endpoint"));
    assertEquals("no longer in the list", conf.get("fs.s3a.secret.key"));
  }

  @Test
  public void testBothMechanismsApply() {
    Configuration conf = new Configuration();
    conf.set("my.custom.thing", "hidden");
    conf.set("fs.s3a.secret.key", "s3secret");
    conf.set("plain.thing", "visible");
    conf.set(MRJobConfig.MR_JOB_REDACTED_PROPERTIES, "my.custom.thing");

    MRJobConfUtil.redact(conf);

    assertEquals(REDACTION_REPLACEMENT_VAL, conf.get("my.custom.thing"));
    assertEquals(REDACTION_REPLACEMENT_VAL, conf.get("fs.s3a.secret.key"));
    assertEquals("visible", conf.get("plain.thing"));
  }

  @Test
  public void testRedactIsIdempotent() {
    Configuration conf = new Configuration();
    conf.set("fs.s3a.secret.key", "s3secret");
    conf.set("plain.thing", "visible");

    MRJobConfUtil.redact(conf);
    MRJobConfUtil.redact(conf);

    assertEquals(REDACTION_REPLACEMENT_VAL, conf.get("fs.s3a.secret.key"));
    assertEquals("visible", conf.get("plain.thing"));
  }

  @Test
  public void testSensitiveConfigKeysListIsPreserved() {
    Configuration conf = new Configuration();
    String patterns = "^my\\.app\\..*\\.token$";
    conf.set(CommonConfigurationKeysPublic.HADOOP_SECURITY_SENSITIVE_CONFIG_KEYS,
        patterns);
    conf.set("my.app.foo.token", "tok");

    MRJobConfUtil.redact(conf);

    assertEquals(patterns, conf.get(
        CommonConfigurationKeysPublic.HADOOP_SECURITY_SENSITIVE_CONFIG_KEYS));
    assertEquals(REDACTION_REPLACEMENT_VAL, conf.get("my.app.foo.token"));

    // A second pass, as happens when the JHS loads the conf the AM wrote,
    // must still use the configured patterns rather than fail.
    conf.set("my.app.bar.token", "tok2");
    MRJobConfUtil.redact(conf);
    assertEquals(REDACTION_REPLACEMENT_VAL, conf.get("my.app.bar.token"));
  }
}
