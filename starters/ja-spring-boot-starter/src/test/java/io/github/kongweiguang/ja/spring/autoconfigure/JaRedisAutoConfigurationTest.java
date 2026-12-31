/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.delivery.InMemoryLiveEventChannel;
import io.github.kongweiguang.ja.agent.delivery.LiveEventChannel;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmission;
import io.github.kongweiguang.ja.agent.governance.LocalExecutionAdmission;
import io.github.kongweiguang.ja.agent.trace.OperationalMetrics;
import io.github.kongweiguang.ja.redis.RedisExecutionAdmission;
import io.github.kongweiguang.ja.redis.RedisLiveEventChannel;
import io.github.kongweiguang.ja.redis.RedisOptions;
import io.github.kongweiguang.ja.starter.common.properties.JaProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaRedisProperties;
import java.lang.reflect.Field;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import redis.clients.jedis.JedisPool;

/**
 * Verifies conditional Spring Boot auto-configuration for optional {@code ja-redis} live events
 * and distributed execution admission.
 *
 * @author kongweiguang
 */
class JaRedisAutoConfigurationTest {
    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    JaObservabilityAutoConfiguration.class,
                    JaRedisAutoConfiguration.class,
                    JaAutoConfiguration.class));

    /** Defaults keep Redis disabled and wire in-memory live events and local admission. */
    @Test
    void disabledByDefaultUsesLocalImplementations() {
        contextRunner
                .withPropertyValues("ja.storage.mode=ephemeral")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).doesNotHaveBean(RedisOptions.class);
                    assertThat(context).doesNotHaveBean(LiveEventChannel.class);
                    assertThat(context).doesNotHaveBean(ExecutionAdmission.class);

                    AgentRuntime runtime = context.getBean(AgentRuntime.class);
                    assertThat(runtime.liveEventChannel()).isInstanceOf(InMemoryLiveEventChannel.class);
                    assertThat(runtime.executionAdmission()).isInstanceOf(LocalExecutionAdmission.class);

                    JaRedisProperties redis = context.getBean(JaProperties.class).getRedis();
                    assertThat(redis.isEnabled()).isFalse();
                    assertThat(redis.getHost()).isEqualTo("localhost");
                    assertThat(redis.getPort()).isEqualTo(6379);
                    assertThat(redis.getDatabase()).isEqualTo(0);
                    assertThat(redis.isSsl()).isFalse();
                    assertThat(redis.getKeyPrefix()).isEqualTo("ja");
                    assertThat(redis.getConnectTimeout()).isEqualTo(Duration.ofSeconds(2L));
                    assertThat(redis.getSocketTimeout()).isEqualTo(Duration.ofSeconds(2L));
                    assertThat(redis.getPermitTtl()).isEqualTo(Duration.ofSeconds(60L));
                    assertThat(redis.getMaxTotalConnections()).isEqualTo(16);
                    assertThat(redis.isLiveEventsEnabled()).isTrue();
                    assertThat(redis.isAdmissionEnabled()).isTrue();
                });
    }

    /** Without a host JedisPool bean, creates one shared pool and wires OperationalMetrics. */
    @Test
    void createsSingleSharedJedisPoolAndWiresOperationalMetricsWhenNoHostPoolProvided()
            throws Exception {
        contextRunner
                .withUserConfiguration(OperationalMetricsConfiguration.class)
                .withPropertyValues(
                        "ja.storage.mode=ephemeral",
                        "ja.agent.redis.enabled=true")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(JedisPool.class);
                    JedisPool sharedPool = context.getBean(JedisPool.class);
                    OperationalMetrics metrics = context.getBean(OperationalMetrics.class);

                    RedisLiveEventChannel channel =
                            (RedisLiveEventChannel) context.getBean(LiveEventChannel.class);
                    RedisExecutionAdmission admission =
                            (RedisExecutionAdmission) context.getBean(ExecutionAdmission.class);

                    assertThat(extractPool(channel)).isSameAs(sharedPool);
                    assertThat(extractPool(admission)).isSameAs(sharedPool);
                    assertThat(readField(admission, "operationalMetrics")).isSameAs(metrics);

                    AgentRuntime runtime = context.getBean(AgentRuntime.class);
                    assertThat(runtime.liveEventChannel()).isSameAs(channel);
                    assertThat(runtime.executionAdmission()).isSameAs(admission);
                });
    }

    /** Enabling Redis with a host JedisPool wires both Redis beans into AgentRuntime. */
    @Test
    void enabledWithJedisPoolRegistersAndWiresBothRedisBeans() {
        contextRunner
                .withUserConfiguration(LazyJedisPoolConfiguration.class)
                .withPropertyValues(
                        "ja.storage.mode=ephemeral",
                        "ja.agent.redis.enabled=true",
                        "ja.agent.redis.key-prefix=cluster-a",
                        "ja.agent.redis.connect-timeout=3s",
                        "ja.agent.redis.socket-timeout=4s",
                        "ja.agent.redis.permit-ttl=45s",
                        "ja.agent.redis.max-total-connections=24")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(RedisOptions.class);
                    assertThat(context.getBean(LiveEventChannel.class))
                            .isInstanceOf(RedisLiveEventChannel.class);
                    assertThat(context.getBean(ExecutionAdmission.class))
                            .isInstanceOf(RedisExecutionAdmission.class);

                    AgentRuntime runtime = context.getBean(AgentRuntime.class);
                    assertThat(runtime.liveEventChannel())
                            .isSameAs(context.getBean(LiveEventChannel.class));
                    assertThat(runtime.executionAdmission())
                            .isSameAs(context.getBean(ExecutionAdmission.class));
                });
    }

    /** Disabling live-events-enabled skips only the Redis live event channel bean. */
    @Test
    void liveEventsDisabledSkipsOnlyLiveEventChannel() {
        contextRunner
                .withUserConfiguration(LazyJedisPoolConfiguration.class)
                .withPropertyValues(
                        "ja.storage.mode=ephemeral",
                        "ja.agent.redis.enabled=true",
                        "ja.agent.redis.live-events-enabled=false")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).doesNotHaveBean(LiveEventChannel.class);
                    assertThat(context.getBean(ExecutionAdmission.class))
                            .isInstanceOf(RedisExecutionAdmission.class);

                    AgentRuntime runtime = context.getBean(AgentRuntime.class);
                    assertThat(runtime.liveEventChannel()).isInstanceOf(InMemoryLiveEventChannel.class);
                    assertThat(runtime.executionAdmission()).isInstanceOf(RedisExecutionAdmission.class);
                });
    }

    /** Disabling admission-enabled skips only the Redis execution admission bean. */
    @Test
    void admissionDisabledSkipsOnlyExecutionAdmission() {
        contextRunner
                .withUserConfiguration(LazyJedisPoolConfiguration.class)
                .withPropertyValues(
                        "ja.storage.mode=ephemeral",
                        "ja.agent.redis.enabled=true",
                        "ja.agent.redis.admission-enabled=false")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(LiveEventChannel.class))
                            .isInstanceOf(RedisLiveEventChannel.class);
                    assertThat(context).doesNotHaveBean(ExecutionAdmission.class);

                    AgentRuntime runtime = context.getBean(AgentRuntime.class);
                    assertThat(runtime.liveEventChannel()).isInstanceOf(RedisLiveEventChannel.class);
                    assertThat(runtime.executionAdmission()).isInstanceOf(LocalExecutionAdmission.class);
                });
    }

    /** Disabling both Redis features skips creating an unused JedisPool bean. */
    @Test
    void bothRedisFeaturesDisabledSkipsJedisPoolCreation() {
        contextRunner
                .withPropertyValues(
                        "ja.storage.mode=ephemeral",
                        "ja.agent.redis.enabled=true",
                        "ja.agent.redis.live-events-enabled=false",
                        "ja.agent.redis.admission-enabled=false")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).doesNotHaveBean(JedisPool.class);
                    assertThat(context).doesNotHaveBean(LiveEventChannel.class);
                    assertThat(context).doesNotHaveBean(ExecutionAdmission.class);
                    AgentRuntime runtime = context.getBean(AgentRuntime.class);
                    assertThat(runtime.liveEventChannel()).isInstanceOf(InMemoryLiveEventChannel.class);
                    assertThat(runtime.executionAdmission()).isInstanceOf(LocalExecutionAdmission.class);
                });
    }

    /** Enabling Redis without optional ja-redis/jedis classes fails fast with actionable guidance. */
    @Test
    void enabledWithoutOptionalModuleFailsFast() {
        contextRunner
                .withPropertyValues(
                        "ja.storage.mode=ephemeral",
                        "ja.agent.redis.enabled=true")
                .withClassLoader(new FilteredClassLoader(
                        "io.github.kongweiguang.ja.redis.",
                        "redis.clients.jedis."))
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .rootCause()
                            .isInstanceOf(IllegalStateException.class)
                            .hasMessageContaining("ja-redis");
                });
    }

    /** Passwords and embedded URI credentials never leak via toString() or JSON serialization. */
    @Test
    void redisPropertiesNeverLeakCredentials() throws Exception {
        JaRedisProperties props = new JaRedisProperties();
        props.setEnabled(true);
        props.setUri("redis://default:embedded-uri-secret@redis.internal:6380/2");
        props.setPassword("SUPER_SECRET_REDIS_PASSWORD");

        String diagnostic = props.toString();
        assertThat(diagnostic)
                .doesNotContain("SUPER_SECRET_REDIS_PASSWORD")
                .doesNotContain("embedded-uri-secret")
                .contains("<redacted>");

        String json = new ObjectMapper().findAndRegisterModules().writeValueAsString(props);
        assertThat(json)
                .doesNotContain("SUPER_SECRET_REDIS_PASSWORD")
                .doesNotContain("embedded-uri-secret");
    }

    private static JedisPool extractPool(Object owner) throws Exception {
        Object bridge = readField(owner, "bridge");
        return (JedisPool) readField(bridge, "jedisPool");
    }

    private static Object readField(Object target, String name) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    @Configuration(proxyBeanMethods = false)
    static class OperationalMetricsConfiguration {
        @Bean
        OperationalMetrics operationalMetrics() {
            return new OperationalMetrics() {
            };
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class LazyJedisPoolConfiguration {
        @Bean(destroyMethod = "close")
        JedisPool jedisPool() {
            return new JedisPool("127.0.0.1", 6379);
        }
    }
}
