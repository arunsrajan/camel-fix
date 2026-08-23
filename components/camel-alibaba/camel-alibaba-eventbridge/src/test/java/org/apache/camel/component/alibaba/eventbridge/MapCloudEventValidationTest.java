/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.camel.component.alibaba.eventbridge;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.aliyun.eventbridge.EventBridgeClient;
import com.aliyun.eventbridge.models.CloudEvent;
import org.apache.camel.Exchange;
import org.apache.camel.component.alibaba.eventbridge.models.ClientConfigurations;
import org.apache.camel.test.junit6.CamelTestSupport;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

class MapCloudEventValidationTest extends CamelTestSupport {

    private EventBridgeClient eventBridgeClient;
    private EventSourceCache eventSourceCache;
    private MapCloudEventValidator validator;

    @BeforeEach
    void initTest() {
        eventBridgeClient = mock(EventBridgeClient.class);
        eventSourceCache = new EventSourceCache(300000L);
        validator = new MapCloudEventValidator(eventSourceCache);
    }

    @Test
    void testValidateAndBuildSuccessWithFullMap() {
        ClientConfigurations config
                = new ClientConfigurations(null, "default-bus", null, null, null, false, true, null, 300000L);

        Map<String, Object> map = new HashMap<>();
        map.put("eventBusName", "my-bus");
        map.put("source", "acs:oss:cn-hangzhou:12345:my-bucket");
        map.put("type", "oss:ObjectCreated:PutObject");
        map.put("id", "event-id-123");
        map.put("specversion", "1.0");
        map.put("subject", "my-object.jpg");
        map.put("time", "2026-08-23T10:15:30Z");
        map.put("datacontenttype", "application/json");
        map.put("dataschema", "http://example.com/schema.json");
        map.put("data", Map.of("fileSize", 1024, "bucket", "my-bucket"));

        CloudEvent event = validator.validateAndBuild(map, config, eventBridgeClient);

        assertThat(event).isNotNull();
        assertThat(event.getSource().toString()).isEqualTo("acs:oss:cn-hangzhou:12345:my-bucket");
        assertThat(event.getType()).isEqualTo("oss:ObjectCreated:PutObject");
        assertThat(event.getId()).isEqualTo("event-id-123");
        assertThat(event.getSubject()).isEqualTo("my-object.jpg");
        assertThat(event.getSpecversion()).isEqualTo("1.0");
        assertThat(event.getDatacontenttype()).isEqualTo("application/json");
        assertThat(event.getDataschema().toString()).isEqualTo("http://example.com/schema.json");
        assertThat(new String(event.getData(), StandardCharsets.UTF_8)).contains("\"fileSize\":1024");
    }

    @Test
    void testValidateAndBuildWithFallbackConfig() {
        ClientConfigurations config
                = new ClientConfigurations(null, "default-bus", "my.custom.app", "order.created", "order-999");

        Map<String, Object> map = new HashMap<>();
        map.put("data", "{\"orderId\":\"999\"}");

        CloudEvent event = validator.validateAndBuild(map, config, eventBridgeClient);

        assertThat(event).isNotNull();
        assertThat(event.getSource().toString()).isEqualTo("my.custom.app");
        assertThat(event.getType()).isEqualTo("order.created");
        assertThat(event.getSubject()).isEqualTo("order-999");
        assertThat(new String(event.getData(), StandardCharsets.UTF_8)).isEqualTo("{\"orderId\":\"999\"}");
    }

    @Test
    void testValidateFailsWhenBusNameMissing() {
        ClientConfigurations config = new ClientConfigurations();
        Map<String, Object> map = Map.of("source", "my.source", "type", "my.type");

        assertThatThrownBy(() -> validator.validateAndBuild(map, config, eventBridgeClient))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Event bus name is required");
    }

    @Test
    void testValidateFailsWhenSourceMissing() {
        ClientConfigurations config = new ClientConfigurations(null, "test-bus", null, null, null);
        Map<String, Object> map = Map.of("type", "my.type");

        assertThatThrownBy(() -> validator.validateAndBuild(map, config, eventBridgeClient))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Event 'source' cannot be empty");
    }

    @Test
    void testValidateFailsWhenTypeMissing() {
        ClientConfigurations config = new ClientConfigurations(null, "test-bus", "my.source", null, null);
        Map<String, Object> map = Map.of("source", "my.source");

        assertThatThrownBy(() -> validator.validateAndBuild(map, config, eventBridgeClient))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Event 'type' cannot be empty");
    }

    @Test
    void testValidateFailsWhenInvalidSpecversion() {
        ClientConfigurations config = new ClientConfigurations(null, "test-bus", null, null, null, false, true);

        Map<String, Object> map = Map.of(
                "source", "my.source",
                "type", "my.type",
                "specversion", "0.3");

        assertThatThrownBy(() -> validator.validateAndBuild(map, config, eventBridgeClient))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid CloudEvent specversion: '0.3'");
    }

    @Test
    void testValidateFailsWhenBlankId() {
        ClientConfigurations config = new ClientConfigurations(null, "test-bus", null, null, null, false, true);

        Map<String, Object> map = Map.of(
                "source", "my.source",
                "type", "my.type",
                "id", "   ");

        assertThatThrownBy(() -> validator.validateAndBuild(map, config, eventBridgeClient))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Event 'id' cannot be blank");
    }

    @Test
    void testValidateFailsWhenInvalidTimeFormat() {
        ClientConfigurations config = new ClientConfigurations(null, "test-bus", null, null, null);

        Map<String, Object> map = Map.of(
                "source", "my.source",
                "type", "my.type",
                "time", "not-a-timestamp");

        assertThatThrownBy(() -> validator.validateAndBuild(map, config, eventBridgeClient))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Event 'time' must be in RFC 3339");
    }

    @Test
    void testValidateEventSourceWithCacheSuccess() {
        ClientConfigurations config = new ClientConfigurations(
                null, "order-bus", null, null, null, true, true, "acs:oss:cn-hangzhou:12345:my-bucket, my.custom.service",
                300000L);

        Map<String, Object> map = Map.of(
                "source", "my.custom.service",
                "type", "service.event");

        CloudEvent event = validator.validateAndBuild(map, config, eventBridgeClient);
        assertThat(event).isNotNull();
        assertThat(event.getSource().toString()).isEqualTo("my.custom.service");
    }

    @Test
    void testValidateEventSourceDisallowedThrowsException() {
        ClientConfigurations config = new ClientConfigurations(
                null, "order-bus", null, null, null, true, true, "my.allowed.service", 300000L);

        Map<String, Object> map = Map.of(
                "source", "unauthorized.source",
                "type", "service.event");

        assertThatThrownBy(() -> validator.validateAndBuild(map, config, eventBridgeClient))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(
                        "Event source 'unauthorized.source' is not in the allowed sources list for bus 'order-bus'");
    }

    @Test
    void testValidateEventSourceWithStaticAllowedSources() {
        ClientConfigurations config = new ClientConfigurations(
                null, "order-bus", null, null, null, true, true, "static.source.one, static.source.two", 300000L);

        Map<String, Object> map = Map.of(
                "source", "static.source.two",
                "type", "service.event");

        CloudEvent event = validator.validateAndBuild(map, config, eventBridgeClient);
        assertThat(event).isNotNull();
        assertThat(event.getSource().toString()).isEqualTo("static.source.two");
    }

    @Test
    void testValidateAndBuildWithAlibabaConstantsKeys() {
        ClientConfigurations config = new ClientConfigurations(null, "fallback-bus", null, null, null);

        Map<String, Object> map = new HashMap<>();
        map.put(org.apache.camel.component.alibaba.eventbridge.constants.AlibabaEventBridgeConstants.EVENT_BUS_NAME,
                "const-bus");
        map.put(org.apache.camel.component.alibaba.eventbridge.constants.AlibabaEventBridgeConstants.EVENT_SOURCE,
                "const.source");
        map.put(org.apache.camel.component.alibaba.eventbridge.constants.AlibabaEventBridgeConstants.EVENT_TYPE, "const.type");
        map.put(org.apache.camel.component.alibaba.eventbridge.constants.AlibabaEventBridgeConstants.EVENT_SUBJECT,
                "const.subject");
        map.put(org.apache.camel.component.alibaba.eventbridge.constants.AlibabaEventBridgeConstants.EVENT_DATA,
                Map.of("key", "val"));

        CloudEvent event = validator.validateAndBuild(map, config, eventBridgeClient);

        assertThat(event).isNotNull();
        assertThat(event.getSource().toString()).isEqualTo("const.source");
        assertThat(event.getType()).isEqualTo("const.type");
        assertThat(event.getSubject()).isEqualTo("const.subject");
        assertThat(new String(event.getData(), StandardCharsets.UTF_8)).contains("\"key\":\"val\"");
    }

    @Test
    void testResolveBatchListOfMaps() {
        ClientConfigurations config = new ClientConfigurations(null, "batch-bus", null, null, null);

        Map<String, Object> event1 = Map.of("source", "app.one", "type", "type.one");
        Map<String, Object> event2 = Map.of("source", "app.two", "type", "type.two");

        Exchange exchange = context.getEndpoint("direct:start").createExchange();
        exchange.getMessage().setBody(List.of(event1, event2));
        List<CloudEvent> events = AlibabaEventBridgeUtils.resolveCloudEvents(
                exchange, config, eventSourceCache, eventBridgeClient);

        assertThat(events).hasSize(2);
        assertThat(events.get(0).getSource().toString()).isEqualTo("app.one");
        assertThat(events.get(1).getSource().toString()).isEqualTo("app.two");
    }
}
