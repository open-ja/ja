/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.actuator;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmission;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmissionPolicy;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RuntimeState;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.spring.autoconfigure.JaAutoConfiguration;
import io.github.kongweiguang.ja.spring.autoconfigure.JaJdbcStoreAutoConfiguration;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.Status;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Verifies {@link JaHealthIndicator} maps runtime lifecycle states and optional JDBC schema
 * probes accurately without invoking any LLM provider ({@code OPS-05}).
 *
 * @author kongweiguang
 */
class JaHealthIndicatorTest {
    /** Reports UP while RUNNING and OUT_OF_SERVICE after DRAINING or CLOSED. */
    @Test
    void reportsUpForRunningAndOutOfServiceForDrainingAndClosed() {
        AgentRuntime runtime = AgentRuntime.builder()
                .model(ModelRef.mock("health-model"))
                .build();
        JaHealthIndicator indicator = new JaHealthIndicator(runtime, "MEMORY", false);

        Health running = indicator.health();
        assertThat(running.getStatus()).isEqualTo(Status.UP);
        assertThat(running.getDetails())
                .containsEntry("runtimeState", RuntimeState.RUNNING.name())
                .containsEntry("activeRuns", 0)
                .containsEntry("activeTools", 0)
                .containsEntry("storeType", "MEMORY")
                .containsEntry("autoRecovery", false);

        runtime.drain(Duration.ofSeconds(1L));
        Health draining = indicator.health();
        assertThat(draining.getStatus()).isEqualTo(Status.OUT_OF_SERVICE);
        assertThat(draining.getDetails())
                .containsEntry("runtimeState", RuntimeState.DRAINING.name());

        runtime.close();
        Health closed = indicator.health();
        assertThat(closed.getStatus()).isEqualTo(Status.OUT_OF_SERVICE);
        assertThat(closed.getDetails())
                .containsEntry("runtimeState", RuntimeState.CLOSED.name());
    }

    /** Reflects hot-swapped runtime instances instead of remaining stuck on a closed reference. */
    @Test
    void supplierConstructorReflectsSwappedRuntimeState() {
        AgentRuntime first = AgentRuntime.builder()
                .model(ModelRef.mock("health-model-1"))
                .build();
        AgentRuntime second = AgentRuntime.builder()
                .model(ModelRef.mock("health-model-2"))
                .build();
        AtomicReference<AgentRuntime> holder = new AtomicReference<>(first);
        JaHealthIndicator indicator = new JaHealthIndicator(holder::get, "MEMORY", false);
        try {
            assertThat(indicator.health().getStatus()).isEqualTo(Status.UP);

            first.close();
            assertThat(indicator.health().getStatus()).isEqualTo(Status.OUT_OF_SERVICE);

            holder.set(second);
            Health swapped = indicator.health();
            assertThat(swapped.getStatus()).isEqualTo(Status.UP);
            assertThat(swapped.getDetails())
                    .containsEntry("runtimeState", RuntimeState.RUNNING.name());

            holder.set(null);
            Health missing = indicator.health();
            assertThat(missing.getStatus()).isEqualTo(Status.DOWN);
            assertThat(missing.getDetails()).containsEntry("runtimeState", "UNAVAILABLE");
        } finally {
            first.close();
            second.close();
        }
    }

    /** Auto-configures the indicator with lightweight JDBC store and schema status when JDBC is active. */
    @Test
    void reportsJdbcStoreAndSchemaStatusViaAutoConfiguration(@TempDir Path tempDir) {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        JaJdbcStoreAutoConfiguration.class,
                        JaAutoConfiguration.class,
                        JaActuatorAutoConfiguration.class))
                .withUserConfiguration(H2DataSourceConfiguration.class)
                .withPropertyValues(
                        "ja.storage.mode=jdbc",
                        "ja.storage.jdbc.auto-install-schema=true",
                        "ja.storage.local.dir=" + tempDir.resolve("data"))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(JaHealthIndicator.class);
                    Health health = context.getBean(JaHealthIndicator.class).health();
                    assertThat(health.getStatus()).isEqualTo(Status.UP);
                    assertThat(health.getDetails())
                            .containsEntry("runtimeState", "RUNNING")
                            .containsEntry("storeType", "JDBC")
                            .containsEntry("autoRecovery", true)
                            .containsEntry("store", "UP")
                            .containsEntry("schema", "OK")
                            .containsEntry("schemaVersion", 1);
                });
    }

    /** Reads node-local permit counts without calling blocking global admission counters. */
    @Test
    void healthUsesLocalAdmissionCountsWithoutInvokingGlobalCounts() {
        AtomicInteger localRunsCalls = new AtomicInteger();
        AtomicInteger localToolsCalls = new AtomicInteger();
        AtomicInteger globalCalls = new AtomicInteger();
        ExecutionAdmission admission = new ExecutionAdmission() {
            @Override
            public ExecutionAdmissionPolicy policy() {
                return ExecutionAdmissionPolicy.defaults();
            }

            @Override
            public AdmissionPermit acquireRun(String tenantId, CancellationToken cancellation) {
                return () -> {
                };
            }

            @Override
            public AdmissionPermit acquireRun(
                    String tenantId, CancellationToken cancellation, Duration maxWait) {
                return () -> {
                };
            }

            @Override
            public Optional<AdmissionPermit> tryAcquireRun(String tenantId) {
                return Optional.of(() -> {
                });
            }

            @Override
            public AdmissionPermit acquireTool(RunKey runKey, CancellationToken cancellation) {
                return () -> {
                };
            }

            @Override
            public AdmissionPermit acquireTool(
                    RunKey runKey, CancellationToken cancellation, Duration remainingBudget) {
                return () -> {
                };
            }

            @Override
            public int activeGlobalRuns() {
                globalCalls.incrementAndGet();
                throw new AssertionError("activeGlobalRuns() must not be called by health()");
            }

            @Override
            public int activeGlobalTools() {
                globalCalls.incrementAndGet();
                throw new AssertionError("activeGlobalTools() must not be called by health()");
            }

            @Override
            public int activeLocalRuns() {
                localRunsCalls.incrementAndGet();
                return 3;
            }

            @Override
            public int activeLocalTools() {
                localToolsCalls.incrementAndGet();
                return 5;
            }

            @Override
            public int activeTenantSlots() {
                return 0;
            }

            @Override
            public void releaseRun(RunKey runKey) {
            }
        };
        try (AgentRuntime runtime = AgentRuntime.builder()
                .model(ModelRef.mock("health-local-model"))
                .executionAdmission(admission)
                .build()) {
            JaHealthIndicator indicator = new JaHealthIndicator(runtime, "MEMORY", false);
            Health health = indicator.health();
            assertThat(health.getStatus()).isEqualTo(Status.UP);
            assertThat(health.getDetails())
                    .containsEntry("activeRuns", 3)
                    .containsEntry("activeTools", 5);
            assertThat(localRunsCalls).hasValue(1);
            assertThat(localToolsCalls).hasValue(1);
            assertThat(globalCalls).hasValue(0);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class H2DataSourceConfiguration {
        @Bean
        DataSource dataSource() {
            JdbcDataSource ds = new JdbcDataSource();
            ds.setURL("jdbc:h2:mem:ja_health_" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
            ds.setUser("sa");
            ds.setPassword("");
            return ds;
        }
    }
}
