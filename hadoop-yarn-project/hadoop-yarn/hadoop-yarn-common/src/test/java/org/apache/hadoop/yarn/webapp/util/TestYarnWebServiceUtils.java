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
package org.apache.hadoop.yarn.webapp.util;

import java.io.StringReader;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.xml.bind.Unmarshaller;
import javax.xml.transform.stream.StreamSource;

import org.apache.hadoop.yarn.webapp.dao.QueueConfigInfo;
import org.apache.hadoop.yarn.webapp.dao.SchedConfUpdateInfo;

import org.eclipse.persistence.jaxb.JAXBContextFactory;
import org.eclipse.persistence.jaxb.MarshallerProperties;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests that {@link YarnWebServiceUtils#toJson} emits the JAXB element-name
 * JSON that the RM web services endpoints deserialize with the MOXy/JAXB
 * resolver. Serializing with plain Jackson bean names makes the RM parse an
 * empty mutation while still answering HTTP 200 (YARN-12082).
 */
public class TestYarnWebServiceUtils {

  private SchedConfUpdateInfo createUpdateInfo() {
    SchedConfUpdateInfo updateInfo = new SchedConfUpdateInfo();
    Map<String, String> params = new HashMap<>();
    params.put("a1", "aVal1");
    updateInfo.getAddQueueInfo().add(new QueueConfigInfo("root.newqueue",
        params));
    updateInfo.getRemoveQueueInfo().add("root.oldqueue");
    HashMap<String, String> globalUpdates = new HashMap<>();
    globalUpdates.put("schedKey1", "schedVal1");
    updateInfo.setGlobalParams(globalUpdates);
    return updateInfo;
  }

  @Test
  public void testToJsonUsesJaxbElementNames() throws Exception {
    String json = YarnWebServiceUtils.toJson(createUpdateInfo(),
        SchedConfUpdateInfo.class);
    // JAXB element names, not Jackson bean names.
    assertTrue(json.contains("\"add-queue\""),
        "element name add-queue missing: " + json);
    assertTrue(json.contains("\"remove-queue\""),
        "element name remove-queue missing: " + json);
    assertTrue(json.contains("\"queue-name\":\"root.newqueue\""),
        "element name queue-name missing: " + json);
    // JAXB map entry notation, not plain maps: MOXy silently drops plain maps.
    // Assertions pair each key with its value inside the same entry object
    // without pinning MOXy's exact whitespace or key/value order.
    assertTrue(json.contains("\"entry\""),
        "queue params not in JAXB entry notation: " + json);
    assertEntryContains(json, "a1", "aVal1");
    assertEntryContains(json, "schedKey1", "schedVal1");
    // No Jackson bean names and no root wrapper element.
    assertFalse(json.contains("addQueueInfo"),
        "Jackson bean name leaked: " + json);
    assertFalse(json.contains("\"sched-conf\""),
        "root wrapper element must be omitted: " + json);
  }

  /**
   * Asserts that a JAXB map entry exists carrying the given key and value
   * pair inside the same entry object, allowing arbitrary whitespace and
   * key/value ordering so the test does not pin MOXy's exact JSON layout.
   */
  private static void assertEntryContains(String json, String key,
      String value) {
    Pattern entryPattern = Pattern.compile(
        "\\{[^{}]*\"key\"\\s*:\\s*\"" + Pattern.quote(key) + "\"[^{}]*\\}");
    Matcher entryMatcher = entryPattern.matcher(json);
    assertTrue(entryMatcher.find(),
        "no JAXB map entry for key " + key + ": " + json);
    String entry = entryMatcher.group();
    Pattern valuePattern = Pattern.compile(
        "\"value\"\\s*:\\s*\"" + Pattern.quote(value) + "\"");
    assertTrue(valuePattern.matcher(entry).find(),
        "map entry for key " + key + " does not carry value " + value
            + ": " + json);
  }

  @Test
  public void testToJsonRoundTripsThroughRmStyleMoxUnmarshaller()
      throws Exception {
    String json = YarnWebServiceUtils.toJson(createUpdateInfo(),
        SchedConfUpdateInfo.class);

    // Deserialize the way the RM resolver does: MOXy context created with
    // JSON_INCLUDE_ROOT=false, unmarshaller bound to the target class.
    javax.xml.bind.JAXBContext context = JAXBContextFactory.createContext(
        new Class<?>[]{SchedConfUpdateInfo.class, QueueConfigInfo.class},
        Collections.singletonMap(MarshallerProperties.JSON_INCLUDE_ROOT,
            false));
    Unmarshaller unmarshaller = context.createUnmarshaller();
    unmarshaller.setProperty(MarshallerProperties.MEDIA_TYPE,
        "application/json");
    SchedConfUpdateInfo parsed = unmarshaller.unmarshal(
        new StreamSource(new StringReader(json)),
        SchedConfUpdateInfo.class).getValue();

    assertEquals(1, parsed.getAddQueueInfo().size(),
        "add-queue entries were dropped: " + json);
    assertEquals("root.newqueue", parsed.getAddQueueInfo().get(0).getQueue());
    assertEquals("aVal1", parsed.getAddQueueInfo().get(0).getParams().get("a1"),
        "queue params were dropped: " + json);
    assertEquals(1, parsed.getRemoveQueueInfo().size());
    assertEquals("root.oldqueue", parsed.getRemoveQueueInfo().get(0));
    assertEquals("schedVal1", parsed.getGlobalParams().get("schedKey1"),
        "global updates were dropped: " + json);
  }
}
