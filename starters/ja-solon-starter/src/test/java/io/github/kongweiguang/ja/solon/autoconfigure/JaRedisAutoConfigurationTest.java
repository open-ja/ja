/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
import io.github.kongweiguang.ja.solon.JaSolonPlugin;
import io.github.kongweiguang.ja.solon.properties.JaPropertiesBinder;
import io.github.kongweiguang.ja.starter.common.properties.JaProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaRedisProperties;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.noear.solon.core.AppContext;
import org.noear.solon.core.Props;
import redis.clients.jedis.JedisPool;

/**
 * Verifies conditional Solon auto-configuration for optional {@code ja-redis} live events and
 * distributed execution admission.
 *
 * @author kongweiguang
 */
class JaRedisAutoConfigurationTest {

    /** Defaults keep Redis disabled and wire in-memory live events and local admission. */
    @Test
    void disabledByDefaultUsesLocalImplementations() {
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");

        withContext(props, ctx -> {
        }, ctx -> {
            AgentRuntime runtime = ctx.getBean(AgentRuntime.class);
            assertThat(runtime.liveEventChannel()).isInstanceOf(InMemoryLiveEventChannel.class);
            assertThat(runtime.executionAdmission()).isInstanceOf(LocalExecutionAdmission.class);
            assertThat(ctx.getBean(ExecutionAdmission.class)).isNull();

            JaRedisProperties redis = ctx.getBean(JaProperties.class).getRedis();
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
    void createsSingleSharedJedisPoolAndWiresOperationalMetricsWhenNoHostPoolProvided() {
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        props.setProperty("ja.agent.redis.enabled", "true");
        OperationalMetrics metrics = new OperationalMetrics() {
        };
        AtomicReference<JedisPool> ownedPoolRef = new AtomicReference<>();

        withContext(props, ctx -> ctx.wrapAndPut(OperationalMetrics.class, metrics), ctx -> {
            assertThat(ctx.getBean(RedisOptions.class)).isNotNull();
            JedisPool sharedPool = ctx.getBean(JedisPool.class);
            assertThat(sharedPool).isNotNull();
            ownedPoolRef.set(sharedPool);

            RedisLiveEventChannel channel =
                    (RedisLiveEventChannel) ctx.getBean(LiveEventChannel.class);
            RedisExecutionAdmission admission =
                    (RedisExecutionAdmission) ctx.getBean(ExecutionAdmission.class);

            try {
                assertThat(extractPool(channel)).isSameAs(sharedPool);
                assertThat(extractPool(admission)).isSameAs(sharedPool);
                assertThat(readField(admission, "operationalMetrics")).isSameAs(metrics);
            } catch (ReflectiveOperationException failure) {
                throw new AssertionError(failure);
            }

            AgentRuntime runtime = ctx.getBean(AgentRuntime.class);
            assertThat(runtime.liveEventChannel()).isSameAs(channel);
            assertThat(runtime.executionAdmission()).isSameAs(admission);
        });

        assertThat(ownedPoolRef.get()).isNotNull();
        assertThat(ownedPoolRef.get().isClosed()).isTrue();
    }

    /** Enabling Redis with a host JedisPool wires both Redis beans into AgentRuntime. */
    @Test
    void enabledWithJedisPoolRegistersAndWiresBothRedisBeans() {
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        props.setProperty("ja.agent.redis.enabled", "true");
        props.setProperty("ja.agent.redis.key-prefix", "cluster-a");
        props.setProperty("ja.agent.redis.connect-timeout", "3s");
        props.setProperty("ja.agent.redis.socket-timeout", "4s");
        props.setProperty("ja.agent.redis.permit-ttl", "45s");
        props.setProperty("ja.agent.redis.max-total-connections", "24");

        try (JedisPool pool = new JedisPool("127.0.0.1", 6379)) {
            withContext(props, ctx -> ctx.wrapAndPut(JedisPool.class, pool), ctx -> {
                assertThat(ctx.getBean(LiveEventChannel.class))
                        .isInstanceOf(RedisLiveEventChannel.class);
                assertThat(ctx.getBean(ExecutionAdmission.class))
                        .isInstanceOf(RedisExecutionAdmission.class);

                AgentRuntime runtime = ctx.getBean(AgentRuntime.class);
                assertThat(runtime.liveEventChannel())
                        .isSameAs(ctx.getBean(LiveEventChannel.class));
                assertThat(runtime.executionAdmission())
                        .isSameAs(ctx.getBean(ExecutionAdmission.class));
            });
        }
    }

    /** Disabling live-events-enabled skips only the Redis live event channel bean. */
    @Test
    void liveEventsDisabledSkipsOnlyLiveEventChannel() {
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        props.setProperty("ja.agent.redis.enabled", "true");
        props.setProperty("ja.agent.redis.live-events-enabled", "false");

        try (JedisPool pool = new JedisPool("127.0.0.1", 6379)) {
            withContext(props, ctx -> ctx.wrapAndPut(JedisPool.class, pool), ctx -> {
                assertThat(ctx.getBean(LiveEventChannel.class))
                        .isInstanceOf(InMemoryLiveEventChannel.class);
                assertThat(ctx.getBean(ExecutionAdmission.class))
                        .isInstanceOf(RedisExecutionAdmission.class);

                AgentRuntime runtime = ctx.getBean(AgentRuntime.class);
                assertThat(runtime.liveEventChannel()).isInstanceOf(InMemoryLiveEventChannel.class);
                assertThat(runtime.executionAdmission()).isInstanceOf(RedisExecutionAdmission.class);
            });
        }
    }

    /** Disabling admission-enabled skips only the Redis execution admission bean. */
    @Test
    void admissionDisabledSkipsOnlyExecutionAdmission() {
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        props.setProperty("ja.agent.redis.enabled", "true");
        props.setProperty("ja.agent.redis.admission-enabled", "false");

        try (JedisPool pool = new JedisPool("127.0.0.1", 6379)) {
            withContext(props, ctx -> ctx.wrapAndPut(JedisPool.class, pool), ctx -> {
                assertThat(ctx.getBean(LiveEventChannel.class))
                        .isInstanceOf(RedisLiveEventChannel.class);
                assertThat(ctx.getBean(ExecutionAdmission.class)).isNull();

                AgentRuntime runtime = ctx.getBean(AgentRuntime.class);
                assertThat(runtime.liveEventChannel()).isInstanceOf(RedisLiveEventChannel.class);
                assertThat(runtime.executionAdmission()).isInstanceOf(LocalExecutionAdmission.class);
            });
        }
    }

    /** Disabling both Redis features skips creating an unused JedisPool bean. */
    @Test
    void bothRedisFeaturesDisabledSkipsJedisPoolCreation() {
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        props.setProperty("ja.agent.redis.enabled", "true");
        props.setProperty("ja.agent.redis.live-events-enabled", "false");
        props.setProperty("ja.agent.redis.admission-enabled", "false");

        withContext(props, ctx -> {
        }, ctx -> {
            assertThat(ctx.getBean(JedisPool.class)).isNull();
            assertThat(ctx.getBean(RedisOptions.class)).isNull();
            assertThat(ctx.getBean(ExecutionAdmission.class)).isNull();
            AgentRuntime runtime = ctx.getBean(AgentRuntime.class);
            assertThat(runtime.liveEventChannel()).isInstanceOf(InMemoryLiveEventChannel.class);
            assertThat(runtime.executionAdmission()).isInstanceOf(LocalExecutionAdmission.class);
        });
    }

    /** Enabling Redis without optional ja-redis on the classpath fails fast with guidance. */
    @Test
    void enabledWithoutOptionalModuleFailsFast() {
        ClassLoader filtered = new ClassLoader(getClass().getClassLoader()) {
            @Override
            protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
                if (name.startsWith("io.github.kongweiguang.ja.redis.")
                        || name.startsWith("redis.clients.jedis.")) {
                    throw new ClassNotFoundException(name);
                }
                return super.loadClass(name, resolve);
            }
        };
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        props.setProperty("ja.agent.redis.enabled", "true");
        AppContext ctx = new AppContext(filtered, props);
        JaSolonPlugin plugin = new JaSolonPlugin();
        plugin.start(ctx);
        try {
            assertThatThrownBy(ctx::start)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("ja-redis");
        } finally {
            ctx.stop();
            plugin.stop();
        }
    }

    /** Binds both kebab-case and camelCase keys and redacts credentials in diagnostics and JSON. */
    @Test
    void redisPropertiesBindAndNeverLeakCredentials() throws Exception {
        Props props = new Props();
        props.setProperty("ja.agent.redis.enabled", "true");
        props.setProperty("ja.agent.redis.uri", "redis://default:embedded-uri-secret@redis.internal:6380/2");
        props.setProperty("ja.agent.redis.password", "SUPER_SECRET_REDIS_PASSWORD");
        props.setProperty("ja.agent.redis.key-prefix", "solon-cluster");
        props.setProperty("ja.agent.redis.connect-timeout", "5s");
        props.setProperty("ja.agent.redis.socketTimeout", "6s");
        props.setProperty("ja.agent.redis.permit-ttl", "90s");
        props.setProperty("ja.agent.redis.max-total-connections", "32");
        props.setProperty("ja.agent.redis.live-events-enabled", "false");
        props.setProperty("ja.agent.redis.admissionEnabled", "true");

        JaRedisProperties redis = JaPropertiesBinder.bind(props).getRedis();
        assertThat(redis.isEnabled()).isTrue();
        assertThat(redis.getKeyPrefix()).isEqualTo("solon-cluster");
        assertThat(redis.getConnectTimeout()).isEqualTo(Duration.ofSeconds(5L));
        assertThat(redis.getSocketTimeout()).isEqualTo(Duration.ofSeconds(6L));
        assertThat(redis.getPermitTtl()).isEqualTo(Duration.ofSeconds(90L));
        assertThat(redis.getMaxTotalConnections()).isEqualTo(32);
        assertThat(redis.isLiveEventsEnabled()).isFalse();
        assertThat(redis.isAdmissionEnabled()).isTrue();

        String diagnostic = redis.toString();
        assertThat(diagnostic)
                .doesNotContain("SUPER_SECRET_REDIS_PASSWORD")
                .doesNotContain("embedded-uri-secret")
                .contains("<redacted>");

        String json = new ObjectMapper().findAndRegisterModules().writeValueAsString(redis);
        assertThat(json)
                .doesNotContain("SUPER_SECRET_REDIS_PASSWORD")
                .doesNotContain("embedded-uri-secret");
    }

    private static JedisPool extractPool(Object owner) throws ReflectiveOperationException {
        Object bridge = readField(owner, "bridge");
        return (JedisPool) readField(bridge, "jedisPool");
    }

    private static Object readField(Object target, String name) throws ReflectiveOperationException {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    private static void withContext(
            Props props, Consumer<AppContext> customizer, Consumer<AppContext> assertion) {
        AppContext ctx = new AppContext(props);
        JaSolonPlugin plugin = new JaSolonPlugin();
        plugin.start(ctx);
        customizer.accept(ctx);
        ctx.start();
        try {
            assertion.accept(ctx);
        } finally {
            ctx.stop();
            plugin.stop();
        }
    }
}
