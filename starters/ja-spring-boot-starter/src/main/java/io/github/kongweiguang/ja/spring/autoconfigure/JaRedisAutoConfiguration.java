/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.autoconfigure;

import io.github.kongweiguang.ja.agent.delivery.LiveEventChannel;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmission;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmissionPolicy;
import io.github.kongweiguang.ja.agent.trace.OperationalMetrics;
import io.github.kongweiguang.ja.redis.RedisExecutionAdmission;
import io.github.kongweiguang.ja.redis.RedisLiveEventChannel;
import io.github.kongweiguang.ja.redis.RedisOptions;
import io.github.kongweiguang.ja.spring.properties.JaProperties;
import io.github.kongweiguang.ja.spring.properties.JaRedisProperties;
import java.net.URI;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.AllNestedConditions;
import org.springframework.boot.autoconfigure.condition.AnyNestedCondition;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import redis.clients.jedis.JedisPool;

/**
 * Optional Spring Boot auto-configuration wiring {@link RedisLiveEventChannel} and
 * {@link RedisExecutionAdmission} when {@code ja.agent.redis.enabled=true} and {@code ja-redis} is
 * on the classpath.
 *
 * <p>Isolated behind {@link ConditionalOnClass} so single-node applications without Jedis carry
 * zero Redis linkage overhead and keep using {@code InMemoryLiveEventChannel} and
 * {@code LocalExecutionAdmission}.
 *
 * @author kongweiguang
 */
@AutoConfiguration(
        after = JaObservabilityAutoConfiguration.class,
        before = JaAutoConfiguration.class)
@ConditionalOnClass(name = {
    "io.github.kongweiguang.ja.redis.RedisLiveEventChannel",
    "io.github.kongweiguang.ja.redis.RedisExecutionAdmission",
    "redis.clients.jedis.JedisPool"
})
@EnableConfigurationProperties(JaProperties.class)
@Conditional(JaRedisAutoConfiguration.RedisEnabledCondition.class)
public class JaRedisAutoConfiguration {
    /**
     * Builds immutable {@link RedisOptions} from {@code ja.agent.redis.*}.
     *
     * <p>When {@code uri} is non-blank, host/port/database/ssl fields are left untouched so URI
     * components are never silently overwritten by property defaults.
     */
    @Bean
    @ConditionalOnMissingBean(RedisOptions.class)
    public RedisOptions jaRedisOptions(JaProperties properties) {
        JaRedisProperties redis = properties.getRedis();
        RedisOptions.Builder builder = RedisOptions.builder();
        String uri = redis.getUri();
        if (uri != null && !uri.isBlank()) {
            builder.uri(URI.create(uri.trim()));
        } else {
            builder.host(redis.getHost())
                    .port(redis.getPort())
                    .database(redis.getDatabase())
                    .ssl(redis.isSsl());
        }
        String password = redis.getPassword();
        if (password != null && !password.isBlank()) {
            builder.password(password);
        }
        if (redis.getKeyPrefix() != null && !redis.getKeyPrefix().isBlank()) {
            builder.keyPrefix(redis.getKeyPrefix());
        }
        if (redis.getConnectTimeout() != null) {
            builder.connectTimeout(redis.getConnectTimeout());
        }
        if (redis.getSocketTimeout() != null) {
            builder.socketTimeout(redis.getSocketTimeout());
        }
        if (redis.getPermitTtl() != null) {
            builder.permitTtl(redis.getPermitTtl());
        }
        return builder.maxTotalConnections(redis.getMaxTotalConnections()).build();
    }

    /**
     * Provides a single shared lazy {@link JedisPool} when at least one Redis feature is enabled
     * and the host application does not supply a pool, avoiding idle pool creation when both
     * features are disabled.
     */
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(JedisPool.class)
    @Conditional(AnyRedisFeatureEnabledCondition.class)
    public JedisPool jaRedisJedisPool(RedisOptions options) {
        return options.createPool();
    }

    /**
     * Creates a {@link RedisLiveEventChannel} sharing the registered {@link JedisPool} bean.
     */
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(LiveEventChannel.class)
    @ConditionalOnProperty(
            prefix = "ja.agent.redis",
            name = "live-events-enabled",
            havingValue = "true",
            matchIfMissing = true)
    public LiveEventChannel redisLiveEventChannel(RedisOptions options, JedisPool jedisPool) {
        return new RedisLiveEventChannel(jedisPool, options);
    }

    /**
     * Creates a {@link RedisExecutionAdmission} governed by {@code ja.agent.admission.*}, sharing
     * the registered {@link JedisPool} and wiring {@link OperationalMetrics} when available.
     */
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(ExecutionAdmission.class)
    @ConditionalOnProperty(
            prefix = "ja.agent.redis",
            name = "admission-enabled",
            havingValue = "true",
            matchIfMissing = true)
    public ExecutionAdmission redisExecutionAdmission(
            RedisOptions options,
            JaProperties properties,
            JedisPool jedisPool,
            ObjectProvider<OperationalMetrics> metricsProvider) {
        ExecutionAdmissionPolicy policy = properties.getAdmission().toExecutionAdmissionPolicy();
        return new RedisExecutionAdmission(
                jedisPool, options, policy, metricsProvider.getIfAvailable());
    }

    /**
     * Activates only when both the global agent switch and {@code ja.agent.redis.enabled} are
     * enabled.
     *
     * @author kongweiguang
     */
    static final class RedisEnabledCondition extends AllNestedConditions {
        RedisEnabledCondition() {
            super(ConfigurationPhase.REGISTER_BEAN);
        }

        @ConditionalOnProperty(prefix = "ja.agent", name = "enabled", havingValue = "true", matchIfMissing = true)
        static class AgentEnabled {
        }

        @ConditionalOnProperty(prefix = "ja.agent.redis", name = "enabled", havingValue = "true")
        static class RedisEnabled {
        }
    }

    /**
     * Matches when at least one Redis-backed capability ({@code live-events-enabled} or
     * {@code admission-enabled}) is active so disabling both skips creating an unused pool.
     *
     * @author kongweiguang
     */
    static final class AnyRedisFeatureEnabledCondition extends AnyNestedCondition {
        AnyRedisFeatureEnabledCondition() {
            super(ConfigurationPhase.REGISTER_BEAN);
        }

        @ConditionalOnProperty(
                prefix = "ja.agent.redis",
                name = "live-events-enabled",
                havingValue = "true",
                matchIfMissing = true)
        static class LiveEventsEnabled {
        }

        @ConditionalOnProperty(
                prefix = "ja.agent.redis",
                name = "admission-enabled",
                havingValue = "true",
                matchIfMissing = true)
        static class AdmissionEnabled {
        }
    }
}
