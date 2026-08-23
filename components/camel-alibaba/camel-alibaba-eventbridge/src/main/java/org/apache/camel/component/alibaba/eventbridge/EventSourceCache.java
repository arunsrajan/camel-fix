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

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import com.aliyun.eventbridge.EventBridgeClient;
import com.aliyun.eventbridge.models.EventBusEntry;
import com.aliyun.eventbridge.models.ListEventBusesRequest;
import com.aliyun.eventbridge.models.ListEventBusesResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * TTL-based in-memory cache that records which Alibaba Cloud EventBridge event bus names are known to exist.
 * <p>
 * When {@code validateEventSource} is enabled, the producer calls {@link #isKnownEventBus(String, EventBridgeClient)}
 * to confirm that the target event bus is present before publishing events. The result is cached per bus name for
 * {@code ttlMillis} milliseconds to avoid repeated API round-trips on every message.
 * <p>
 * Note: The Alibaba Cloud EventBridge SDK ({@code eventbridge-client}) exposes
 * {@link EventBridgeClient#listEventBuses(ListEventBusesRequest)} as the only discovery API. There is no SDK method for
 * listing event sources registered on a bus; source identity validation against a static whitelist is handled
 * separately via the {@code allowedEventSources} endpoint option.
 */
final class EventSourceCache {

    private static final Logger LOG = LoggerFactory.getLogger(EventSourceCache.class);

    /**
     * Maximum number of event bus entries to request per page when scanning for a specific bus name.
     */
    private static final int PAGE_LIMIT = 100;

    private final Map<String, CacheEntry> cache = new ConcurrentHashMap<>();
    private final long ttlMillis;

    EventSourceCache(long ttlMillis) {
        this.ttlMillis = ttlMillis;
    }

    /**
     * Returns {@code true} if the named event bus is known to exist in Alibaba Cloud EventBridge.
     * <p>
     * The lookup result is cached for {@link #ttlMillis}. When {@code client} is {@code null} the method returns
     * {@code true} to avoid blocking event publishing in environments where dynamic validation is not available (e.g.
     * in unit tests with a mocked client registry).
     *
     * @param  eventBusName the event bus name to check; must not be {@code null}
     * @param  client       the EventBridge SDK client; may be {@code null}
     * @return              {@code true} if the bus exists or cannot be determined, {@code false} if the bus is
     *                      definitively absent
     */
    boolean isKnownEventBus(String eventBusName, EventBridgeClient client) {
        if (client == null) {
            return true;
        }

        long now = System.currentTimeMillis();
        CacheEntry entry = cache.get(eventBusName);
        if (entry != null && !entry.isExpired(now)) {
            return entry.exists;
        }

        boolean exists = fetchEventBusExists(eventBusName, client);
        cache.put(eventBusName, new CacheEntry(exists, now + ttlMillis));
        return exists;
    }

    /**
     * Calls {@link EventBridgeClient#listEventBuses(ListEventBusesRequest)} with a {@code namePrefix} filter matching
     * {@code eventBusName} and pages through all results until an exact match is found or all pages have been
     * exhausted.
     *
     * @param  eventBusName the bus name to look for
     * @param  client       a non-null EventBridge client
     * @return              {@code true} if a bus with exactly that name exists
     */
    boolean fetchEventBusExists(String eventBusName, EventBridgeClient client) {
        try {
            String nextToken = null;
            do {
                ListEventBusesRequest request = new ListEventBusesRequest()
                        .setNamePrefix(eventBusName)
                        .setLimit(PAGE_LIMIT);
                if (nextToken != null) {
                    request.setNextToken(nextToken);
                }

                ListEventBusesResponse response = client.listEventBuses(request);
                List<EventBusEntry> buses = response.getEventBuses();
                if (buses != null) {
                    for (EventBusEntry bus : buses) {
                        if (eventBusName.equals(bus.getEventBusName())) {
                            return true;
                        }
                    }
                }
                nextToken = response.getNextToken();
            } while (nextToken != null && !nextToken.isEmpty());

        } catch (Exception e) {
            LOG.warn("Failed to verify event bus '{}' existence via Alibaba Cloud EventBridge API: {}",
                    eventBusName, e.getMessage());
            // Treat lookup failure as non-fatal — allow the publish to proceed and let
            // the EventBridge service return its own error if the bus is truly missing.
            return true;
        }
        return false;
    }

    /**
     * Returns an unmodifiable view of the currently cached bus names (those whose entries have not yet expired).
     * Intended for testing and diagnostics only.
     */
    Set<String> cachedBusNames() {
        return Collections.unmodifiableSet(cache.keySet());
    }

    void clear() {
        cache.clear();
    }

    void invalidate(String eventBusName) {
        if (eventBusName != null) {
            cache.remove(eventBusName);
        }
    }

    private static final class CacheEntry {
        private final boolean exists;
        private final long expiryTime;

        private CacheEntry(boolean exists, long expiryTime) {
            this.exists = exists;
            this.expiryTime = expiryTime;
        }

        private boolean isExpired(long now) {
            return now >= expiryTime;
        }
    }
}
