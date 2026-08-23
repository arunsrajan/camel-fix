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
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Date;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import com.aliyun.eventbridge.EventBridgeClient;
import com.aliyun.eventbridge.models.CloudEvent;
import com.aliyun.eventbridge.util.EventBuilder;
import com.google.gson.Gson;
import org.apache.camel.component.alibaba.eventbridge.constants.AlibabaEventBridgeConstants;
import org.apache.camel.component.alibaba.eventbridge.models.ClientConfigurations;
import org.apache.camel.util.ObjectHelper;

/**
 * Validates and constructs Alibaba Cloud {@link CloudEvent} instances from a user-supplied {@link Map} body.
 * <p>
 * Two independent validation modes are supported:
 * <ul>
 * <li><b>CloudEvents 1.0 spec validation</b> ({@code validateEventSpec=true}, the default): enforces that
 * {@code specversion}, {@code id}, {@code time}, and {@code dataschema} conform to the CloudEvents 1.0
 * specification.</li>
 * <li><b>Event bus existence validation</b> ({@code validateEventSource=true}): confirms that the target event bus
 * exists in Alibaba Cloud EventBridge via {@link EventBridgeClient#listEventBuses}. Additionally, if
 * {@code allowedEventSources} is configured, the CloudEvent {@code source} URI is checked against that static
 * comma-separated whitelist.</li>
 * </ul>
 */
final class MapCloudEventValidator {

    private static final Gson GSON = new Gson();
    private static final String DEFAULT_SPECVERSION = "1.0";

    private final EventSourceCache eventSourceCache;

    public MapCloudEventValidator(EventSourceCache eventSourceCache) {
        this.eventSourceCache = eventSourceCache;
    }

    public CloudEvent validateAndBuild(Map<?, ?> map, ClientConfigurations configuration, EventBridgeClient client) {
        if (map == null || map.isEmpty()) {
            throw new IllegalArgumentException("Event map cannot be null or empty");
        }

        // 1. Resolve and validate Event Bus Name
        String eventBusName
                = resolveString(getMapValue(map, AlibabaEventBridgeConstants.EVENT_BUS_NAME, null),
                        configuration.eventBusName());
        if (ObjectHelper.isEmpty(eventBusName)) {
            throw new IllegalArgumentException("Event bus name is required");
        }

        // 2. Resolve and validate Event Source
        String source = resolveString(getMapValue(map, AlibabaEventBridgeConstants.EVENT_SOURCE, "source"),
                configuration.eventSource());
        if (ObjectHelper.isEmpty(source)) {
            throw new IllegalArgumentException("Event 'source' cannot be empty");
        }
        URI sourceUri;
        try {
            sourceUri = URI.create(source);
        } catch (Exception e) {
            throw new IllegalArgumentException("Event 'source' is not a valid URI: " + source, e);
        }

        // 3. Resolve and validate Event Type
        String type = resolveString(getMapValue(map, AlibabaEventBridgeConstants.EVENT_TYPE, "type"),
                configuration.eventType());
        if (ObjectHelper.isEmpty(type)) {
            throw new IllegalArgumentException("Event 'type' cannot be empty");
        }

        // 4. Validate CloudEvents 1.0 Spec Constraints
        if (configuration.validateEventSpec()) {
            validateSpecConstraints(map);
        }

        // 5. Validate Event Source against Alibaba Cloud / Static Whitelist
        if (configuration.validateEventSource()) {
            validateEventSource(source, eventBusName, configuration, client);
        }

        // 6. Build CloudEvent
        EventBuilder builder = EventBuilder.builder()
                .withSource(sourceUri)
                .withType(type)
                .withAliyunEventBus(eventBusName);

        String id = resolveString(getMapValue(map, "id", null), null);
        if (ObjectHelper.isNotEmpty(id)) {
            builder.withId(id);
        }

        String subject = resolveString(getMapValue(map, AlibabaEventBridgeConstants.EVENT_SUBJECT, "subject"),
                configuration.eventSubject());
        if (ObjectHelper.isNotEmpty(subject)) {
            builder.withSubject(subject);
        }

        Date time = parseTime(getMapValue(map, "time", null));
        if (time != null) {
            builder.withTime(time);
        }

        String data = serializeData(getMapValue(map, AlibabaEventBridgeConstants.EVENT_DATA, "data"));
        if (data != null) {
            builder.withJsonStringData(data);
        }

        CloudEvent event = builder.build();

        String dataContentType = resolveString(getMapValue(map, "datacontenttype", null), null);
        if (ObjectHelper.isNotEmpty(dataContentType)) {
            event.setDatacontenttype(dataContentType);
        }

        String dataSchema = resolveString(getMapValue(map, "dataschema", null), null);
        if (ObjectHelper.isNotEmpty(dataSchema)) {
            try {
                URI.create(dataSchema);
                event.setDataschema(dataSchema);
            } catch (Exception e) {
                throw new IllegalArgumentException("Event 'dataschema' is not a valid URI: " + dataSchema, e);
            }
        }

        return event;
    }

    private Object getMapValue(Map<?, ?> map, String primaryKey, String secondaryKey) {
        if (map == null) {
            return null;
        }
        Object val = map.get(primaryKey);
        if (val != null) {
            return val;
        }
        return secondaryKey != null ? map.get(secondaryKey) : null;
    }

    private void validateSpecConstraints(Map<?, ?> map) {
        Object specversionObj = map.get("specversion");
        if (specversionObj != null) {
            String specversion = specversionObj.toString().trim();
            if (!DEFAULT_SPECVERSION.equals(specversion)) {
                throw new IllegalArgumentException(
                        "Invalid CloudEvent specversion: '" + specversion
                                                   + "'. Only '" + DEFAULT_SPECVERSION + "' is supported.");
            }
        }

        Object idObj = map.get("id");
        if (idObj != null && idObj.toString().trim().isEmpty()) {
            throw new IllegalArgumentException("Event 'id' cannot be blank when provided");
        }
    }

    private void validateEventSource(
            String source, String eventBusName, ClientConfigurations configuration, EventBridgeClient client) {
        // 1. Confirm the target event bus exists via the Alibaba Cloud SDK.
        //    EventBridgeClient.listEventBuses(ListEventBusesRequest) is the only discovery API
        //    available in this SDK version; there is no listEventSources method.
        if (eventSourceCache != null && !eventSourceCache.isKnownEventBus(eventBusName, client)) {
            throw new IllegalArgumentException(
                    String.format("Event bus '%s' does not exist in Alibaba Cloud EventBridge", eventBusName));
        }

        // 2. If a static allowedEventSources whitelist is configured, validate the CloudEvent
        //    source URI against it.
        Set<String> allowedSources = parseAllowedSources(configuration.allowedEventSources());
        if (!allowedSources.isEmpty() && !allowedSources.contains(source)) {
            throw new IllegalArgumentException(
                    String.format("Event source '%s' is not in the allowed sources list for bus '%s'. Allowed: %s",
                            source, eventBusName, allowedSources));
        }
    }

    private Set<String> parseAllowedSources(String allowedSourcesString) {
        if (ObjectHelper.isEmpty(allowedSourcesString)) {
            return new HashSet<>();
        }
        Set<String> sources = new HashSet<>();
        for (String part : allowedSourcesString.split(",")) {
            String trimmed = part.trim();
            if (!trimmed.isEmpty()) {
                sources.add(trimmed);
            }
        }
        return sources;
    }

    private String resolveString(Object value, String fallback) {
        if (value == null) {
            return fallback;
        }
        String str = value.toString().trim();
        return str.isEmpty() ? fallback : str;
    }

    private Date parseTime(Object timeObj) {
        if (timeObj == null) {
            return null;
        }
        if (timeObj instanceof Date date) {
            return date;
        }
        if (timeObj instanceof Instant instant) {
            return Date.from(instant);
        }
        if (timeObj instanceof Number number) {
            return new Date(number.longValue());
        }
        if (timeObj instanceof String timeString) {
            try {
                Instant instant = Instant.from(DateTimeFormatter.ISO_DATE_TIME.parse(timeString));
                return Date.from(instant);
            } catch (DateTimeParseException e) {
                throw new IllegalArgumentException(
                        "Event 'time' must be in RFC 3339 / ISO-8601 format: " + timeString, e);
            }
        }
        return null;
    }

    private String serializeData(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof String stringValue) {
            return stringValue;
        }
        if (value instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        try {
            return GSON.toJson(value);
        } catch (Exception e) {
            throw new IllegalArgumentException("Unable to serialize event data as JSON", e);
        }
    }
}
