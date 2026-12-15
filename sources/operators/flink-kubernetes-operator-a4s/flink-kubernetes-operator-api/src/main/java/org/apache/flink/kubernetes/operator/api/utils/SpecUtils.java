/*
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

package org.apache.flink.kubernetes.operator.api.utils;

import org.apache.flink.kubernetes.operator.api.AbstractFlinkResource;
import org.apache.flink.kubernetes.operator.api.reconciler.ReconciliationMetadata;
import org.apache.flink.kubernetes.operator.api.spec.AbstractFlinkSpec;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import javax.annotation.Nullable;

/** Spec utilities. */
public class SpecUtils {
    public static final String INTERNAL_METADATA_JSON_KEY = "resource_metadata";
    private static final ObjectMapper objectMapper = new ObjectMapper();
    private static final String LEGACY_METADATA_FIELD = "metadata";
    private static final String A4S_SINGLE_RESCALE = "a4sSingleRescaleEnabled";
    private static final String PENDING_A4S_SINGLE_RESCALE = "pendingA4sSingleRescaleEnabled";
    private static final String PENDING_SAVEPOINT_REDEPLOY = "pendingSavepointRedeploy";
    private static final String PENDING_SAVEPOINT_CANCELLATION = "pendingSavepointCancellation";

    /**
     * Deserializes the spec and custom metadata object from JSON.
     *
     * @param specWithMetaString JSON string.
     * @param specClass Spec class for deserialization.
     * @param <T> Spec type.
     * @return SpecWithMeta of spec and meta.
     */
    public static <T extends AbstractFlinkSpec> SpecWithMeta<T> deserializeSpecWithMeta(
            @Nullable String specWithMetaString, Class<T> specClass) {
        if (specWithMetaString == null) {
            return null;
        }

        try {
            ObjectNode wrapper = (ObjectNode) objectMapper.readTree(specWithMetaString);
            ObjectNode internalMeta = (ObjectNode) wrapper.remove(INTERNAL_METADATA_JSON_KEY);
            if (internalMeta == null) {
                // migrating from old format
                wrapper.remove("apiVersion");
                return new SpecWithMeta<>(objectMapper.treeToValue(wrapper, specClass), null);
            } else {
                var extension = internalMeta.remove(LEGACY_METADATA_FIELD);
                var metadata =
                        objectMapper.convertValue(internalMeta, ReconciliationMetadata.class);
                if (extension != null) {
                    metadata.setA4sSingleRescaleEnabled(readBoolean(extension, A4S_SINGLE_RESCALE));
                    metadata.setPendingA4sSingleRescaleEnabled(
                            readBoolean(extension, PENDING_A4S_SINGLE_RESCALE));
                    metadata.setPendingSavepointRedeploy(
                            Boolean.TRUE.equals(
                                    readBoolean(extension, PENDING_SAVEPOINT_REDEPLOY)));
                    metadata.setPendingSavepointCancellation(
                            Boolean.TRUE.equals(
                                    readBoolean(extension, PENDING_SAVEPOINT_CANCELLATION)));
                }
                return new SpecWithMeta<>(
                        objectMapper.treeToValue(wrapper.get("spec"), specClass), metadata);
            }
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Could not deserialize spec, this indicates a bug...", e);
        }
    }

    /**
     * Serializes the spec and custom meta information into a JSON string.
     *
     * @param spec Flink resource spec.
     * @param relatedResource Related Flink resource for creating the meta object.
     * @return Serialized json.
     */
    public static String writeSpecWithMeta(
            AbstractFlinkSpec spec, AbstractFlinkResource<?, ?> relatedResource) {
        return writeSpecWithMeta(spec, ReconciliationMetadata.from(relatedResource));
    }

    /**
     * Serializes the spec and custom meta information into a JSON string.
     *
     * @param spec Flink resource spec.
     * @param metadata Reconciliation meta object.
     * @return Serialized json.
     */
    public static String writeSpecWithMeta(
            AbstractFlinkSpec spec, ReconciliationMetadata metadata) {

        ObjectNode wrapper = objectMapper.createObjectNode();

        wrapper.set("spec", objectMapper.valueToTree(checkNotNull(spec)));
        ObjectNode serializedMetadata = objectMapper.valueToTree(checkNotNull(metadata));
        var applied = metadata.getA4sSingleRescaleEnabled();
        var pending = metadata.getPendingA4sSingleRescaleEnabled();
        if (applied != null || pending != null || metadata.isPendingSavepointRedeploy()) {
            // Older operators discard this legacy object before strictly decoding internal
            // metadata.
            var extension = serializedMetadata.putObject(LEGACY_METADATA_FIELD);
            if (applied != null) {
                extension.put(A4S_SINGLE_RESCALE, applied.booleanValue());
            }
            if (pending != null) {
                extension.put(PENDING_A4S_SINGLE_RESCALE, pending.booleanValue());
            }
            if (metadata.isPendingSavepointRedeploy()) {
                extension.put(PENDING_SAVEPOINT_REDEPLOY, true);
            }
            if (metadata.isPendingSavepointCancellation()) {
                extension.put(PENDING_SAVEPOINT_CANCELLATION, true);
            }
        }
        wrapper.set(INTERNAL_METADATA_JSON_KEY, serializedMetadata);

        try {
            return objectMapper.writeValueAsString(wrapper);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Could not serialize spec, this indicates a bug...", e);
        }
    }

    // We do not have access to  Flink's Preconditions from here
    private static <T> T checkNotNull(T object) {
        if (object == null) {
            throw new NullPointerException();
        } else {
            return object;
        }
    }

    public static <T> T clone(T object) {
        if (object == null) {
            return null;
        }
        try {
            return (T)
                    objectMapper.readValue(
                            objectMapper.writeValueAsString(object), object.getClass());
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    @Nullable
    private static Boolean readBoolean(JsonNode extension, String field) {
        var value = extension.path(field);
        return value.isBoolean() ? value.booleanValue() : null;
    }
}
