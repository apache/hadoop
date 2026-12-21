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
package org.apache.hadoop.yarn.api.records.timelineservice;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.type.TypeFactory;
import com.fasterxml.jackson.module.jaxb.JaxbAnnotationIntrospector;
import org.apache.hadoop.yarn.api.records.timelineservice.reader.TimelineDomainReader;
import org.apache.hadoop.yarn.api.records.timelineservice.writer.TimelineDomainWriter;
import org.junit.jupiter.api.Test;

/**
 * Pins the JSON names of a v2 domain PUT to the collector: the 3.4 names
 * are written and read.
 */
public class TestTimelineDomainJson {

  /**
   * Reads like a 3.4 collector, whose YarnJacksonJaxbJsonProvider takes JAXB
   * names and fails on unknown properties.
   */
  private static final ObjectMapper MAPPER_34 = new ObjectMapper()
      .setAnnotationIntrospector(
          new JaxbAnnotationIntrospector(TypeFactory.defaultInstance()));

  @Test
  void writerOutputParsesAs34() throws Exception {
    TimelineDomain domain = new TimelineDomain();
    domain.setId("domain_1");
    domain.setOwner("user1");
    domain.setReaders("user1 group1");
    domain.setWriters("user1");
    domain.setCreatedTime(1700000000000L);
    domain.setModifiedTime(1700000000001L);

    ByteArrayOutputStream out = new ByteArrayOutputStream();
    new TimelineDomainWriter().writeTo(domain, TimelineDomain.class, null,
        null, null, null, out);
    String json = new String(out.toByteArray(), StandardCharsets.UTF_8);

    assertFalse(json.contains("null"), json);
    TimelineDomain parsed = MAPPER_34.readValue(json, TimelineDomain.class);
    assertEquals("domain_1", parsed.getId());
    assertEquals("user1", parsed.getOwner());
    assertEquals(Long.valueOf(1700000000000L), parsed.getCreatedTime());
    assertEquals(Long.valueOf(1700000000001L), parsed.getModifiedTime());
  }

  @Test
  void readerAccepts34Names() throws Exception {
    TimelineDomain domain = readDomain("{\"id\":\"domain_1\","
        + "\"owner\":\"user1\",\"createdtime\":1700000000000,"
        + "\"modifiedtime\":1700000000001}");
    assertEquals("domain_1", domain.getId());
    assertEquals(Long.valueOf(1700000000000L), domain.getCreatedTime());
    assertEquals(Long.valueOf(1700000000001L), domain.getModifiedTime());
  }

  private static TimelineDomain readDomain(String json) throws Exception {
    return new TimelineDomainReader().readFrom(TimelineDomain.class, null,
        null, null, null,
        new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)));
  }
}
