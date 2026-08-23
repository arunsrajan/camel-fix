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
package org.apache.camel.component.alibaba.eventbridge.constants;

import org.apache.camel.spi.Metadata;

public final class AlibabaEventBridgeProperties extends AlibabaEventBridgeHeaders {

    @Metadata(label = "producer", description = "Operation to perform", javaType = "String")
    public static final String OPERATION = "CamelAlibabaEventBridgeOperation";

    @Metadata(label = "producer", description = "Validate event source against event bus sources", javaType = "Boolean")
    public static final String VALIDATE_EVENT_SOURCE = "CamelAlibabaEventBridgeValidateEventSource";

    @Metadata(label = "producer", description = "Validate CloudEvents 1.0 specification constraints on map fields",
              javaType = "Boolean")
    public static final String VALIDATE_EVENT_SPEC = "CamelAlibabaEventBridgeValidateEventSpec";

    @Metadata(label = "producer", description = "Comma-separated list of allowed event sources", javaType = "String")
    public static final String ALLOWED_EVENT_SOURCES = "CamelAlibabaEventBridgeAllowedEventSources";

    @Metadata(label = "producer", description = "TTL in milliseconds for cached bus event sources", javaType = "Long")
    public static final String EVENT_SOURCE_CACHE_TTL = "CamelAlibabaEventBridgeEventSourceCacheTtl";

    private AlibabaEventBridgeProperties() {
    }
}
