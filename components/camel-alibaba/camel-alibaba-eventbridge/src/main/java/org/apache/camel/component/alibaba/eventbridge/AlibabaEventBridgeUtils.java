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

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.aliyun.eventbridge.EventBridgeClient;
import com.aliyun.eventbridge.models.CloudEvent;
import com.aliyun.eventbridge.models.Config;
import com.aliyun.eventbridge.models.PutEventsResponse;
import com.aliyun.eventbridge.models.PutEventsResponseEntry;
import com.aliyun.eventbridge.util.EventBuilder;
import com.google.gson.Gson;
import org.apache.camel.Exchange;
import org.apache.camel.component.alibaba.common.OpenApiClientSupport;
import org.apache.camel.component.alibaba.eventbridge.constants.AlibabaEventBridgeConstants;
import org.apache.camel.component.alibaba.eventbridge.constants.AlibabaEventBridgeProperties;
import org.apache.camel.component.alibaba.eventbridge.models.ClientConfigurations;
import org.apache.camel.util.ObjectHelper;

public final class AlibabaEventBridgeUtils {

    private static final Gson GSON = new Gson();

    private AlibabaEventBridgeUtils() {
    }

    public static EventBridgeClient createClient(AlibabaEventBridgeEndpoint endpoint) {
        if (ObjectHelper.isEmpty(endpoint.getRegion()) && ObjectHelper.isEmpty(endpoint.getEndpoint())) {
            throw new IllegalArgumentException("Region or endpoint is required");
        }

        Config config = new Config();
        config.setAccessKeyId(OpenApiClientSupport.resolveAccessKey(endpoint.getAccessKey(), endpoint.getServiceKeys()));
        config.setAccessKeySecret(OpenApiClientSupport.resolveSecretKey(endpoint.getSecretKey(), endpoint.getServiceKeys()));
        if (ObjectHelper.isNotEmpty(endpoint.getRegion())) {
            config.setRegionId(endpoint.getRegion());
        }
        if (ObjectHelper.isNotEmpty(endpoint.getEndpoint())) {
            config.setEndpoint(endpoint.getEndpoint());
        }
        return new EventBridgeClient(config);
    }

    public static ClientConfigurations createClientConfigurations(AlibabaEventBridgeEndpoint endpoint, Exchange exchange) {
        return new ClientConfigurations(
                OpenApiClientSupport.resolveString(exchange, AlibabaEventBridgeProperties.OPERATION, endpoint.getOperation()),
                OpenApiClientSupport.resolveString(exchange, AlibabaEventBridgeProperties.EVENT_BUS_NAME,
                        endpoint.getEventBusName()),
                OpenApiClientSupport.resolveString(exchange, AlibabaEventBridgeProperties.EVENT_SOURCE,
                        endpoint.getEventSource()),
                OpenApiClientSupport.resolveString(exchange, AlibabaEventBridgeProperties.EVENT_TYPE, endpoint.getEventType()),
                OpenApiClientSupport.resolveString(exchange, AlibabaEventBridgeProperties.EVENT_SUBJECT,
                        endpoint.getEventSubject()),
                resolveBoolean(exchange, AlibabaEventBridgeProperties.VALIDATE_EVENT_SOURCE,
                        endpoint.isValidateEventSource()),
                resolveBoolean(exchange, AlibabaEventBridgeProperties.VALIDATE_EVENT_SPEC,
                        endpoint.isValidateEventSpec()),
                OpenApiClientSupport.resolveString(exchange, AlibabaEventBridgeProperties.ALLOWED_EVENT_SOURCES,
                        endpoint.getAllowedEventSources()),
                resolveLong(exchange, AlibabaEventBridgeProperties.EVENT_SOURCE_CACHE_TTL,
                        endpoint.getEventSourceCacheTtl()));
    }

    public static List<CloudEvent> resolveCloudEvents(Exchange exchange, ClientConfigurations configuration) {
        return resolveCloudEvents(exchange, configuration, null, null);
    }

    public static List<CloudEvent> resolveCloudEvents(
            Exchange exchange, ClientConfigurations configuration,
            EventSourceCache eventSourceCache, EventBridgeClient client) {
        Object body = exchange.getMessage().getBody();
        List<CloudEvent> events = new ArrayList<>();
        MapCloudEventValidator mapValidator = new MapCloudEventValidator(eventSourceCache);

        if (body instanceof List<?> listBody) {
            for (Object item : listBody) {
                events.add(toCloudEvent(item, configuration, mapValidator, client));
            }
            return events;
        }

        events.add(toCloudEvent(body, configuration, mapValidator, client));
        return events;
    }

    private static CloudEvent toCloudEvent(
            Object body, ClientConfigurations configuration,
            MapCloudEventValidator mapValidator, EventBridgeClient client) {
        if (body instanceof CloudEvent cloudEvent) {
            return cloudEvent;
        }

        if (body instanceof Map<?, ?> mapBody) {
            return mapValidator.validateAndBuild(mapBody, configuration, client);
        }

        if (body instanceof String stringBody) {
            if (ObjectHelper.isEmpty(configuration.eventSource())
                    || ObjectHelper.isEmpty(configuration.eventType())
                    || ObjectHelper.isEmpty(configuration.eventBusName())) {
                throw new IllegalArgumentException("Event source, type and event bus name are required when body is a string");
            }

            EventBuilder builder = EventBuilder.builder()
                    .withSource(URI.create(configuration.eventSource()))
                    .withType(configuration.eventType())
                    .withAliyunEventBus(configuration.eventBusName())
                    .withJsonStringData(stringBody);

            if (ObjectHelper.isNotEmpty(configuration.eventSubject())) {
                builder.withSubject(configuration.eventSubject());
            }
            return builder.build();
        }

        throw new IllegalArgumentException("Exchange body must be a CloudEvent, Map or JSON string");
    }

    public static Boolean resolveBoolean(Exchange exchange, String name, Boolean endpointValue) {
        Boolean value = exchange.getIn().getHeader(name, Boolean.class);
        if (value == null) {
            value = exchange.getProperty(name, Boolean.class);
        }
        if (value == null) {
            value = endpointValue;
        }
        return value != null ? value : false;
    }

    public static Long resolveLong(Exchange exchange, String name, Long endpointValue) {
        Long value = exchange.getIn().getHeader(name, Long.class);
        if (value == null) {
            value = exchange.getProperty(name, Long.class);
        }
        if (value == null) {
            value = endpointValue;
        }
        return value;
    }

    public static Map<String, Object> toPutEventsMap(PutEventsResponse response) {
        Map<String, Object> map = new HashMap<>();
        map.put(AlibabaEventBridgeConstants.EVENT_RESPONSE_REQUEST_IDENTIFIER, response.getRequestId());
        map.put(AlibabaEventBridgeConstants.EVENT_RESPONSE_RESOURCE_OWNER_ACCOUNT_IDENTIFIER,
                response.getResourceOwnerAccountId());
        map.put(AlibabaEventBridgeConstants.EVENT_RESPONSE_FAILED_ENTRY_COUNT, response.getFailedEntryCount());

        if (response.getEntryList() != null) {
            List<Map<String, Object>> entries = new ArrayList<>();
            for (PutEventsResponseEntry entry : response.getEntryList()) {
                Map<String, Object> entryMap = new HashMap<>();
                entryMap.put(AlibabaEventBridgeConstants.EVENT_RESPONSE_ID, entry.getEventId());
                entryMap.put(AlibabaEventBridgeConstants.EVENT_RESPONSE_ERROR_CODE, entry.getErrorCode());
                entryMap.put(AlibabaEventBridgeConstants.EVENT_RESPONSE_ERROR_MESSAGE, entry.getErrorMessage());
                entries.add(entryMap);
            }
            map.put(AlibabaEventBridgeConstants.EVENT_RESPONSE_ENTRY_LIST, entries);
        }
        return map;
    }

    public static byte[] toBytes(String value) {
        return value != null ? value.getBytes(StandardCharsets.UTF_8) : new byte[0];
    }
}
