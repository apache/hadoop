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
package org.apache.hadoop.yarn.api.records.timelineservice.writer;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.type.TypeFactory;
import com.fasterxml.jackson.module.jaxb.JaxbAnnotationIntrospector;
import org.apache.hadoop.yarn.api.records.timelineservice.TimelineEntities;

import javax.ws.rs.Consumes;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.MultivaluedMap;
import javax.ws.rs.ext.MessageBodyWriter;
import javax.ws.rs.ext.Provider;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.annotation.Annotation;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;

/**
 * We have defined a dedicated Writer for TimelineEntities,
 * aimed at adapting to the Jersey2 framework to ensure
 * that TimelineEntities can be converted into JSON format.
 */
@Provider
@Consumes(MediaType.APPLICATION_JSON)
public class TimelineEntitiesWriter implements MessageBodyWriter<TimelineEntities> {

  private static final ObjectMapper OBJECT_MAPPER = newObjectMapper();

  private static ObjectMapper newObjectMapper() {
    // Mirror YarnJacksonJaxbJsonProvider.configObjectMapper (the 3.4 shape):
    // JAXB-annotation-driven serialization with NON_NULL inclusion, so the
    // emitted JSON is identical to what a 3.4.x client sends and is accepted
    // by both a 3.4.3 collector and this reader.
    ObjectMapper mapper = new ObjectMapper();
    mapper.setAnnotationIntrospector(
        new JaxbAnnotationIntrospector(TypeFactory.defaultInstance()));
    mapper.setSerializationInclusion(JsonInclude.Include.NON_NULL);
    return mapper;
  }

  @Override
  public boolean isWriteable(Class<?> type, Type genericType,
      Annotation[] annotations, MediaType mediaType) {
    return type == TimelineEntities.class;
  }

  @Override
  public void writeTo(TimelineEntities timelineEntities, Class<?> type, Type genericType,
      Annotation[] annotations, MediaType mediaType, MultivaluedMap<String, Object> httpHeaders,
      OutputStream entityStream) throws IOException, WebApplicationException {
    String entity = OBJECT_MAPPER.writeValueAsString(timelineEntities);
    entityStream.write(entity.getBytes(StandardCharsets.UTF_8));
  }

  @Override
  public long getSize(TimelineEntities timelineEntities, Class<?> type,
      Type genericType, Annotation[] annotations, MediaType mediaType) {
    return -1L;
  }
}
