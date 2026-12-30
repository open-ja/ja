/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol;

import io.github.kongweiguang.ja.ai.error.JaException;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Immutable registry of {@link ProtocolAdapter} instances keyed by lowercased protocol identifier.
 *
 * <p>Preserves registration order for deterministic capability listing and diagnostic output while
 * guaranteeing lock-free concurrent lookups across request threads.
 *
 * @author kongweiguang
 */
public final class ProtocolAdapterRegistry {
    private final Map<String, ProtocolAdapter> adaptersById;

    private ProtocolAdapterRegistry(Map<String, ProtocolAdapter> adaptersById) {
        this.adaptersById = Collections.unmodifiableMap(new LinkedHashMap<>(adaptersById));
    }

    /** Creates an empty builder for assembling a custom immutable registry. */
    public static Builder builder() {
        return new Builder();
    }

    /** Creates an immutable registry containing the supplied adapters in encounter order. */
    public static ProtocolAdapterRegistry of(Collection<? extends ProtocolAdapter> adapters) {
        Objects.requireNonNull(adapters, "adapters");
        return builder().registerAll(adapters).build();
    }

    /** Creates a mutable builder pre-populated with all adapters from this registry. */
    public Builder toBuilder() {
        return builder().registerAll(adaptersById.values());
    }

    /**
     * Looks up a registered adapter case-insensitively by {@code protocolId}.
     *
     * @param protocolId protocol identifier, possibly {@code null} or blank
     * @return matching adapter when registered, otherwise {@link Optional#empty()}
     */
    public Optional<ProtocolAdapter> find(String protocolId) {
        if (protocolId == null || protocolId.isBlank()) {
            return Optional.empty();
        }
        return Optional.ofNullable(adaptersById.get(normalizeId(protocolId)));
    }

    /**
     * Resolves a registered adapter by {@code protocolId}, rejecting missing or blank identifiers.
     *
     * @param protocolId non-blank registered protocol identifier
     * @return matching {@link ProtocolAdapter}
     * @throws JaException when {@code protocolId} is blank or not registered
     */
    public ProtocolAdapter require(String protocolId) {
        return find(protocolId).orElseThrow(() ->
                JaException.invalidArgument("Unsupported protocol adapter: " + protocolId));
    }

    /** Returns an unmodifiable view of all registered protocol identifiers in registration order. */
    public Set<String> protocolIds() {
        return Collections.unmodifiableSet(adaptersById.keySet());
    }

    /** Returns an immutable list of all registered adapters in registration order. */
    public List<ProtocolAdapter> adapters() {
        return List.copyOf(adaptersById.values());
    }

    /** Normalizes protocol identifiers consistently using {@link Locale#ROOT}. */
    private static String normalizeId(String protocolId) {
        String trimmed = protocolId.trim();
        if (trimmed.isEmpty()) {
            throw JaException.invalidArgument("protocolId cannot be blank");
        }
        return trimmed.toLowerCase(Locale.ROOT);
    }

    /**
     * Fluent builder producing immutable {@link ProtocolAdapterRegistry} snapshots.
     *
     * @author kongweiguang
     */
    public static final class Builder {
        private final LinkedHashMap<String, ProtocolAdapter> adapters = new LinkedHashMap<>();

        private Builder() {
        }

        /**
         * Registers an adapter under its normalized {@link ProtocolAdapter#protocolId()}, replacing
         * any prior registration with the same normalized identifier so callers can override
         * built-in adapters cleanly.
         *
         * @param adapter non-null protocol adapter
         * @return this builder
         */
        public Builder register(ProtocolAdapter adapter) {
            Objects.requireNonNull(adapter, "adapter");
            String rawId = Objects.requireNonNull(adapter.protocolId(), "adapter.protocolId()");
            adapters.put(normalizeId(rawId), adapter);
            return this;
        }

        /** Registers every adapter in {@code items} in encounter order. */
        public Builder registerAll(Collection<? extends ProtocolAdapter> items) {
            Objects.requireNonNull(items, "items");
            for (ProtocolAdapter adapter : items) {
                register(adapter);
            }
            return this;
        }

        /** Builds an immutable {@link ProtocolAdapterRegistry} snapshot. */
        public ProtocolAdapterRegistry build() {
            return new ProtocolAdapterRegistry(adapters);
        }
    }
}
