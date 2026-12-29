/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.autoconfigure;

import io.github.kongweiguang.ja.agent.delivery.LiveEventChannel;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmission;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmissionPolicy;
import io.github.kongweiguang.ja.agent.trace.OperationalMetrics;
import io.github.kongweiguang.ja.redis.RedisExecutionAdmission;
import io.github.kongweiguang.ja.redis.RedisLiveEventChannel;
import io.github.kongweiguang.ja.redis.RedisOptions;
import io.github.kongweiguang.ja.solon.properties.JaProperties;
import io.github.kongweiguang.ja.solon.properties.JaRedisProperties;
import java.net.URI;
import java.util.Deque;
import org.noear.solon.core.AppContext;
import redis.clients.jedis.JedisPool;

/**
 * Optional Solon auto-configuration creating {@link RedisLiveEventChannel} and
 * {@link RedisExecutionAdmission} when {@code ja.agent.redis.enabled=true}.
 *
 * <p>Isolated in its own class so applications omitting {@code ja-redis} never trigger
 * missing-class linkage errors. If the host already registers a {@link JedisPool} bean, that
 * caller-owned pool is reused while starter-created channel/admission handles are recorded for
 * plugin shutdown.
 *
 * @author kongweiguang
 */
public final class JaRedisAutoConfiguration {
    private JaRedisAutoConfiguration() {
    }

    /**
     * Builds immutable {@link RedisOptions} from {@code ja.agent.redis.*}.
     *
     * <p>When {@code uri} is non-blank, host/port/database/ssl fields are left untouched so URI
     * components are never silently overwritten by property defaults.
     */
    public static RedisOptions buildOptions(JaRedisProperties redis) {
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
     * Returns the host {@link RedisOptions} bean or builds and registers one shared immutable
     * instance in {@code context} so pool, live events, and admission reuse identical settings.
     */
    public static RedisOptions resolveOrCreateOptions(AppContext context, JaProperties properties) {
        RedisOptions existingOptions = context.getBean(RedisOptions.class);
        if (existingOptions != null) {
            return existingOptions;
        }
        RedisOptions created = buildOptions(properties.getRedis());
        context.wrapAndPut(RedisOptions.class, created);
        return created;
    }

    /**
     * Returns the host {@link JedisPool} bean or lazily creates, registers, and tracks one shared
     * pool on {@code ownedCloseables} so live events and admission share connection limits.
     */
    public static JedisPool resolveOrCreatePool(
            AppContext context, JaProperties properties, Deque<AutoCloseable> ownedCloseables) {
        JedisPool existingPool = context.getBean(JedisPool.class);
        if (existingPool != null) {
            return existingPool;
        }
        JedisPool created = resolveOrCreateOptions(context, properties).createPool();
        ownedCloseables.push(created);
        context.wrapAndPut(JedisPool.class, created);
        return created;
    }

    /**
     * Creates a {@link RedisLiveEventChannel} reusing the shared {@link JedisPool} bean and
     * records the starter-created channel on {@code ownedCloseables} for clean plugin shutdown.
     */
    public static LiveEventChannel createLiveEventChannel(
            AppContext context, JaProperties properties, Deque<AutoCloseable> ownedCloseables) {
        RedisOptions options = resolveOrCreateOptions(context, properties);
        JedisPool sharedPool = resolveOrCreatePool(context, properties, ownedCloseables);
        RedisLiveEventChannel channel = new RedisLiveEventChannel(sharedPool, options);
        ownedCloseables.push(channel);
        return channel;
    }

    /**
     * Creates a {@link RedisExecutionAdmission} governed by {@code ja.agent.admission.*}, reusing
     * the shared {@link JedisPool} and wiring {@link OperationalMetrics} when available, recording
     * the starter-created instance on {@code ownedCloseables}.
     */
    public static ExecutionAdmission createExecutionAdmission(
            AppContext context, JaProperties properties, Deque<AutoCloseable> ownedCloseables) {
        RedisOptions options = resolveOrCreateOptions(context, properties);
        ExecutionAdmissionPolicy policy = properties.getAdmission().toExecutionAdmissionPolicy();
        JedisPool sharedPool = resolveOrCreatePool(context, properties, ownedCloseables);
        OperationalMetrics metrics = context.getBean(OperationalMetrics.class);
        RedisExecutionAdmission admission =
                new RedisExecutionAdmission(sharedPool, options, policy, metrics);
        ownedCloseables.push(admission);
        return admission;
    }
}
