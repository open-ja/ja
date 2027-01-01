/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.actuator;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.run.RuntimeState;
import io.github.kongweiguang.ja.starter.common.autoconfigure.JaHealthProbe;
import java.util.Objects;
import java.util.function.Supplier;
import javax.sql.DataSource;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;

/**
 * Lightweight Spring Actuator {@link HealthIndicator} exposing local Ja runtime liveness and
 * optional JDBC store/schema readiness without ever invoking a remote LLM provider.
 *
 * <p>{@link RuntimeState#RUNNING} maps to {@code UP} (unless the optional JDBC probe fails), while
 * {@link RuntimeState#DRAINING}, {@link RuntimeState#CLOSING}, and {@link RuntimeState#CLOSED} map
 * to {@code OUT_OF_SERVICE} so load balancers stop routing traffic promptly during graceful shutdown.
 *
 * @author kongweiguang
 */
public class JaHealthIndicator implements HealthIndicator {
    private final Supplier<AgentRuntime> runtimeSupplier;
    private final String storeType;
    private final boolean autoRecovery;
    private final DataSource dataSource;

    /** Creates a health indicator reporting local runtime metrics without a JDBC probe. */
    public JaHealthIndicator(AgentRuntime runtime, String storeType, boolean autoRecovery) {
        this(runtime, storeType, autoRecovery, null);
    }

    /**
     * Creates a health indicator with an optional JDBC {@link DataSource} probed via a lightweight
     * connection validity check and single-row {@code ja_schema_meta} lookup.
     */
    public JaHealthIndicator(
            AgentRuntime runtime, String storeType, boolean autoRecovery, DataSource dataSource) {
        this(requireRuntimeSupplier(runtime), storeType, autoRecovery, dataSource);
    }

    /**
     * Creates a health indicator backed by a live {@link AgentRuntime} supplier so hot-swapping
     * runtimes always report the active instance's health instead of a closed startup reference.
     */
    public JaHealthIndicator(
            Supplier<AgentRuntime> runtimeSupplier, String storeType, boolean autoRecovery) {
        this(runtimeSupplier, storeType, autoRecovery, null);
    }

    /**
     * Creates a health indicator backed by a live {@link AgentRuntime} supplier and an optional
     * JDBC {@link DataSource} probe.
     */
    public JaHealthIndicator(
            Supplier<AgentRuntime> runtimeSupplier,
            String storeType,
            boolean autoRecovery,
            DataSource dataSource) {
        this.runtimeSupplier = Objects.requireNonNull(runtimeSupplier, "runtimeSupplier");
        this.storeType = storeType == null || storeType.isBlank() ? "UNKNOWN" : storeType;
        this.autoRecovery = autoRecovery;
        this.dataSource = dataSource;
    }

    /** Validates a direct runtime reference eagerly while delegating to the supplier path. */
    private static Supplier<AgentRuntime> requireRuntimeSupplier(AgentRuntime runtime) {
        AgentRuntime required = Objects.requireNonNull(runtime, "runtime");
        return () -> required;
    }

    /** Computes current runtime health strictly from local state and optional JDBC probe. */
    @Override
    public Health health() {
        AgentRuntime runtime = runtimeSupplier.get();
        if (runtime == null) {
            Health.Builder builder = Health.down()
                    .withDetail("runtimeState", "UNAVAILABLE")
                    .withDetail("storeType", storeType)
                    .withDetail("autoRecovery", autoRecovery);
            if ("JDBC".equalsIgnoreCase(storeType) && dataSource != null) {
                probeJdbc(builder, null);
            }
            return builder.build();
        }
        RuntimeState state = runtime.state();
        Health.Builder builder = state == RuntimeState.RUNNING
                ? Health.up()
                : Health.outOfService();
        builder.withDetail("runtimeState", state.name())
                .withDetail("activeRuns", runtime.executionAdmission().activeLocalRuns())
                .withDetail("activeTools", runtime.executionAdmission().activeLocalTools())
                .withDetail("storeType", storeType)
                .withDetail("autoRecovery", autoRecovery);

        if ("JDBC".equalsIgnoreCase(storeType) && dataSource != null) {
            probeJdbc(builder, state);
        }
        return builder.build();
    }

    /** Checks database reachability and {@code ja_schema_meta} schema version without leaking SQL errors. */
    private void probeJdbc(Health.Builder builder, RuntimeState state) {
        JaHealthProbe.ProbeResult result = JaHealthProbe.probeJdbc(dataSource);
        builder.withDetail("store", result.store())
                .withDetail("schema", result.schema());
        if (result.schemaVersion() != null) {
            builder.withDetail("schemaVersion", result.schemaVersion());
        }
        if (!result.isHealthy()) {
            builder.down();
            if (result.sqlState() != null) {
                builder.withDetail("sqlState", result.sqlState());
            }
            if (result.errorCode() != null) {
                builder.withDetail("errorCode", result.errorCode());
            }
            return;
        }
        if (state != null && state != RuntimeState.RUNNING) {
            builder.outOfService();
        }
    }
}
