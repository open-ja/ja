/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.autoconfigure;

import io.github.kongweiguang.ja.redis.RedisOptions;
import io.github.kongweiguang.ja.starter.common.properties.JaRedisProperties;
import java.net.URI;

/**
 * Shared builder translating {@link JaRedisProperties} into immutable {@link RedisOptions}.
 *
 * <p>Isolated so starters omitting optional {@code ja-redis} never link against Redis or Jedis.
 *
 * @author kongweiguang
 */
public final class JaRedisSupport {
    private JaRedisSupport() {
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
        if (redis.getPermitRenewInterval() != null) {
            builder.permitRenewInterval(redis.getPermitRenewInterval());
        }
        return builder.maxTotalConnections(redis.getMaxTotalConnections()).build();
    }
}
