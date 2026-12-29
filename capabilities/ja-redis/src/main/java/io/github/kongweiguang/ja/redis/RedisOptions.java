/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.redis;

import io.github.kongweiguang.ja.ai.error.JaException;
import java.net.URI;
import java.time.Duration;
import java.util.Locale;
import java.util.Objects;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

/**
 * Immutable connection, namespace, and permit-lease configuration for {@code ja-redis}.
 *
 * <p>{@link #toString()} always redacts {@code password} and any userinfo embedded in {@code uri}
 * so credentials cannot leak into logs or exception diagnostics.
 *
 * @author kongweiguang
 */
public final class RedisOptions {
    private static final String DEFAULT_HOST = "localhost";
    private static final int DEFAULT_PORT = 6379;
    private static final int DEFAULT_DATABASE = 0;
    private static final String DEFAULT_KEY_PREFIX = "ja";
    private static final Duration DEFAULT_CONNECT_TIMEOUT = Duration.ofSeconds(2L);
    private static final Duration DEFAULT_SOCKET_TIMEOUT = Duration.ofSeconds(2L);
    private static final Duration DEFAULT_PERMIT_TTL = Duration.ofSeconds(60L);
    private static final Duration MIN_DEFAULT_RENEW_INTERVAL = Duration.ofMillis(100L);
    private static final int DEFAULT_MAX_TOTAL_CONNECTIONS = 16;
    private static final String REDACTED = "<redacted>";

    private static final RedisOptions DEFAULTS = builder().build();

    private final URI uri;
    private final String host;
    private final int port;
    private final String password;
    private final int database;
    private final boolean ssl;
    private final String keyPrefix;
    private final Duration connectTimeout;
    private final Duration socketTimeout;
    private final Duration permitTtl;
    private final Duration permitRenewInterval;
    private final int maxTotalConnections;

    private RedisOptions(Builder builder) {
        this.uri = builder.uri;
        this.host = builder.host;
        this.port = builder.port;
        this.password = builder.password;
        this.database = builder.database;
        this.ssl = builder.ssl;
        this.keyPrefix = builder.keyPrefix;
        this.connectTimeout = builder.connectTimeout;
        this.socketTimeout = builder.socketTimeout;
        this.permitTtl = builder.permitTtl;
        this.permitRenewInterval = builder.permitRenewInterval;
        this.maxTotalConnections = builder.maxTotalConnections;
    }

    /** Returns a new mutable builder initialized with safe local defaults. */
    public static Builder builder() {
        return new Builder();
    }

    /** Returns the shared default options targeting {@code localhost:6379} with prefix {@code ja}. */
    public static RedisOptions defaults() {
        return DEFAULTS;
    }

    /** Returns the optional Redis connection URI ({@code redis://} or {@code rediss://}). */
    public URI uri() {
        return uri;
    }

    /** Returns the Redis host used when {@link #uri()} is {@code null}. */
    public String host() {
        return host;
    }

    /** Returns the Redis TCP port used when {@link #uri()} is {@code null}. */
    public int port() {
        return port;
    }

    /** Returns the optional Redis password used when {@link #uri()} is {@code null}. */
    public String password() {
        return password;
    }

    /** Returns the Redis logical database index used when {@link #uri()} is {@code null}. */
    public int database() {
        return database;
    }

    /** Returns whether TLS is enabled when {@link #uri()} is {@code null}. */
    public boolean ssl() {
        return ssl;
    }

    /** Returns the normalized namespace prefix with leading and trailing colons removed. */
    public String keyPrefix() {
        return keyPrefix;
    }

    /** Returns the TCP connection establishment timeout. */
    public Duration connectTimeout() {
        return connectTimeout;
    }

    /** Returns the socket read/write timeout. */
    public Duration socketTimeout() {
        return socketTimeout;
    }

    /** Returns the lease TTL applied to distributed admission permits. */
    public Duration permitTtl() {
        return permitTtl;
    }

    /** Returns the background renewal cadence for held admission permits. */
    public Duration permitRenewInterval() {
        return permitRenewInterval;
    }

    /** Returns the maximum number of pooled Jedis connections. */
    public int maxTotalConnections() {
        return maxTotalConnections;
    }

    /**
     * Builds a new {@link JedisPool} from these options.
     *
     * <p>Both URI and host/port configurations funnel through {@link DefaultJedisClientConfig} so
     * timeouts, pool bounds, TLS, credentials, and database precedence behave identically across
     * all deployment shapes (URI {@code /db} wins when present; otherwise {@link #database()}
     * applies).
     */
    public JedisPool createPool() {
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(maxTotalConnections);
        // Match maxIdle to maxTotal to prevent connection churn under steady concurrency,
        // and bound pool borrow waits to connectTimeout instead of blocking indefinitely.
        poolConfig.setMaxIdle(maxTotalConnections);
        poolConfig.setMaxWait(connectTimeout);
        int connectMs = toTimeoutMillis(connectTimeout);
        int socketMs = toTimeoutMillis(socketTimeout);

        String targetHost;
        int targetPort;
        boolean targetSsl;
        int targetDatabase;
        DefaultJedisClientConfig.Builder clientConfig = DefaultJedisClientConfig.builder()
                .connectionTimeoutMillis(connectMs)
                .socketTimeoutMillis(socketMs);
        if (uri != null) {
            targetHost = uri.getHost();
            targetPort = uri.getPort() == -1 ? DEFAULT_PORT : uri.getPort();
            targetSsl = "rediss".equalsIgnoreCase(uri.getScheme());
            targetDatabase = parseUriDatabase(uri, database);
            applyUriUserInfo(uri, clientConfig);
            if (password != null && !password.isEmpty()) {
                clientConfig.password(password);
            }
        } else {
            targetHost = host;
            targetPort = port;
            targetSsl = ssl;
            targetDatabase = database;
            if (password != null && !password.isEmpty()) {
                clientConfig.password(password);
            }
        }
        clientConfig.database(targetDatabase).ssl(targetSsl);
        return new JedisPool(poolConfig, new HostAndPort(targetHost, targetPort), clientConfig.build());
    }

    /** Extracts optional ACL username and password from decoded URI userinfo without AIOOBE. */
    private static void applyUriUserInfo(URI target, DefaultJedisClientConfig.Builder clientConfig) {
        String userInfo = target.getUserInfo();
        if (userInfo == null || userInfo.isEmpty()) {
            return;
        }
        int colonIndex = userInfo.indexOf(':');
        if (colonIndex >= 0) {
            String uriUser = userInfo.substring(0, colonIndex);
            String uriPassword = userInfo.substring(colonIndex + 1);
            if (!uriUser.isEmpty()) {
                clientConfig.user(uriUser);
            }
            if (!uriPassword.isEmpty()) {
                clientConfig.password(uriPassword);
            }
        } else {
            clientConfig.user(userInfo);
        }
    }

    /** Returns a diagnostic summary with password and URI userinfo strictly redacted. */
    @Override
    public String toString() {
        return "RedisOptions{"
                + "uri=" + redactUri(uri)
                + ", host='" + host + '\''
                + ", port=" + port
                + ", password=" + (password == null ? "null" : REDACTED)
                + ", database=" + database
                + ", ssl=" + ssl
                + ", keyPrefix='" + keyPrefix + '\''
                + ", connectTimeout=" + connectTimeout
                + ", socketTimeout=" + socketTimeout
                + ", permitTtl=" + permitTtl
                + ", permitRenewInterval=" + permitRenewInterval
                + ", maxTotalConnections=" + maxTotalConnections
                + '}';
    }

    /** Converts a positive duration to a bounded Jedis millisecond timeout without overflow. */
    private static int toTimeoutMillis(Duration duration) {
        long millis;
        try {
            millis = duration.toMillis();
        } catch (ArithmeticException overflow) {
            return Integer.MAX_VALUE;
        }
        if (millis <= 0L) {
            return 1;
        }
        return (int) Math.min(Integer.MAX_VALUE, millis);
    }

    /** Parses the optional leading {@code /<db>} path segment from a Redis URI. */
    private static int parseUriDatabase(URI target, int fallbackDatabase) {
        String path = target.getPath();
        if (path == null || path.isEmpty() || "/".equals(path)) {
            return fallbackDatabase;
        }
        String segment = path.startsWith("/") ? path.substring(1) : path;
        int slashIndex = segment.indexOf('/');
        if (slashIndex >= 0) {
            segment = segment.substring(0, slashIndex);
        }
        if (segment.isEmpty()) {
            return fallbackDatabase;
        }
        try {
            int parsed = Integer.parseInt(segment);
            if (parsed < 0) {
                throw JaException.invalidArgument("Redis URI database index cannot be negative");
            }
            return parsed;
        } catch (NumberFormatException invalid) {
            throw JaException.invalidArgument("Invalid Redis URI database index: " + segment);
        }
    }

    /** Strips raw userinfo from a URI while preserving scheme, host, port, path, and query shape. */
    private static String redactUri(URI target) {
        if (target == null) {
            return "null";
        }
        String rawUserInfo = target.getRawUserInfo();
        if (rawUserInfo == null || rawUserInfo.isEmpty()) {
            return target.toString();
        }
        String rawAuthority = target.getRawAuthority();
        String hostAndPort = rawAuthority == null
                ? ""
                : rawAuthority.substring(rawAuthority.indexOf('@') + 1);
        StringBuilder sb = new StringBuilder();
        if (target.getScheme() != null) {
            sb.append(target.getScheme()).append("://");
        }
        sb.append(REDACTED).append('@').append(hostAndPort);
        if (target.getRawPath() != null) {
            sb.append(target.getRawPath());
        }
        if (target.getRawQuery() != null) {
            sb.append('?').append(target.getRawQuery());
        }
        if (target.getRawFragment() != null) {
            sb.append('#').append(target.getRawFragment());
        }
        return sb.toString();
    }

    /** Normalizes {@code keyPrefix} by trimming whitespace and stripping outer colons. */
    private static String normalizeKeyPrefix(String raw) {
        Objects.requireNonNull(raw, "keyPrefix");
        String trimmed = raw.trim();
        int start = 0;
        int end = trimmed.length();
        while (start < end && trimmed.charAt(start) == ':') {
            start++;
        }
        while (end > start && trimmed.charAt(end - 1) == ':') {
            end--;
        }
        String normalized = trimmed.substring(start, end);
        if (normalized.isBlank()) {
            throw JaException.invalidArgument("keyPrefix cannot be blank");
        }
        return normalized;
    }

    private static Duration requirePositive(Duration value, String fieldName) {
        Objects.requireNonNull(value, fieldName);
        if (value.isZero() || value.isNegative()) {
            throw JaException.invalidArgument(fieldName + " must be positive");
        }
        return value;
    }

    /** Fluent builder for {@link RedisOptions}. */
    public static final class Builder {
        private URI uri;
        private String host = DEFAULT_HOST;
        private int port = DEFAULT_PORT;
        private String password;
        private int database = DEFAULT_DATABASE;
        private boolean ssl;
        private String keyPrefix = DEFAULT_KEY_PREFIX;
        private Duration connectTimeout = DEFAULT_CONNECT_TIMEOUT;
        private Duration socketTimeout = DEFAULT_SOCKET_TIMEOUT;
        private Duration permitTtl = DEFAULT_PERMIT_TTL;
        private Duration permitRenewInterval;
        private int maxTotalConnections = DEFAULT_MAX_TOTAL_CONNECTIONS;

        private Builder() {
        }

        /** Sets an optional {@code redis://} or {@code rediss://} URI. */
        public Builder uri(URI uri) {
            this.uri = uri;
            return this;
        }

        /** Sets the Redis hostname used when {@code uri} is not supplied. */
        public Builder host(String host) {
            this.host = host;
            return this;
        }

        /** Sets the Redis TCP port ({@code 1..65535}). */
        public Builder port(int port) {
            this.port = port;
            return this;
        }

        /** Sets the optional Redis password. */
        public Builder password(String password) {
            this.password = password;
            return this;
        }

        /** Sets the Redis database index ({@code >= 0}). */
        public Builder database(int database) {
            this.database = database;
            return this;
        }

        /** Sets whether TLS is enabled when {@code uri} is not supplied. */
        public Builder ssl(boolean ssl) {
            this.ssl = ssl;
            return this;
        }

        /** Sets the key namespace prefix (normalized by stripping leading/trailing {@code :}). */
        public Builder keyPrefix(String keyPrefix) {
            this.keyPrefix = keyPrefix;
            return this;
        }

        /** Sets the TCP connect timeout (strictly positive). */
        public Builder connectTimeout(Duration connectTimeout) {
            this.connectTimeout = connectTimeout;
            return this;
        }

        /** Sets the socket read/write timeout (strictly positive). */
        public Builder socketTimeout(Duration socketTimeout) {
            this.socketTimeout = socketTimeout;
            return this;
        }

        /** Sets the distributed admission permit lease TTL (strictly positive). */
        public Builder permitTtl(Duration permitTtl) {
            this.permitTtl = permitTtl;
            return this;
        }

        /**
         * Sets the permit renewal interval; defaults to {@code max(100ms, permitTtl / 3)} when
         * {@code permitTtl > 100ms}, or {@code permitTtl / 3} for shorter test TTLs.
         */
        public Builder permitRenewInterval(Duration permitRenewInterval) {
            this.permitRenewInterval = permitRenewInterval;
            return this;
        }

        /** Sets the maximum number of pooled Jedis connections ({@code >= 1}). */
        public Builder maxTotalConnections(int maxTotalConnections) {
            this.maxTotalConnections = maxTotalConnections;
            return this;
        }

        /** Validates every field and constructs an immutable {@link RedisOptions} snapshot. */
        public RedisOptions build() {
            if (uri != null) {
                String scheme = uri.getScheme();
                if (scheme == null) {
                    throw JaException.invalidArgument("uri scheme must be redis or rediss");
                }
                String lower = scheme.toLowerCase(Locale.ROOT);
                if (!"redis".equals(lower) && !"rediss".equals(lower)) {
                    throw JaException.invalidArgument(
                            "Unsupported Redis URI scheme: " + scheme + " (expected redis or rediss)");
                }
                String uriHost = uri.getHost();
                if (uriHost == null || uriHost.isBlank()) {
                    throw JaException.invalidArgument("Redis URI must include a host");
                }
                int uriPort = uri.getPort();
                if (uriPort != -1 && (uriPort < 1 || uriPort > 65535)) {
                    throw JaException.invalidArgument("Redis URI port must be between 1 and 65535");
                }
                // Eagerly validate optional /<db> segment at build time rather than in createPool().
                parseUriDatabase(uri, database);
                String rawUserInfo = uri.getRawUserInfo();
                if (rawUserInfo != null
                        && !rawUserInfo.isEmpty()
                        && password != null
                        && !password.isEmpty()) {
                    throw JaException.invalidArgument(
                            "Cannot specify both Redis URI userinfo and separate password");
                }
            }
            Objects.requireNonNull(host, "host");
            if (host.isBlank()) {
                throw JaException.invalidArgument("host cannot be blank");
            }
            if (port < 1 || port > 65535) {
                throw JaException.invalidArgument("port must be between 1 and 65535");
            }
            if (database < 0) {
                throw JaException.invalidArgument("database cannot be negative");
            }
            this.keyPrefix = normalizeKeyPrefix(keyPrefix);
            this.connectTimeout = requirePositive(connectTimeout, "connectTimeout");
            this.socketTimeout = requirePositive(socketTimeout, "socketTimeout");
            this.permitTtl = requirePositive(permitTtl, "permitTtl");
            if (this.permitRenewInterval == null) {
                Duration third = this.permitTtl.dividedBy(3L);
                if (MIN_DEFAULT_RENEW_INTERVAL.compareTo(this.permitTtl) < 0) {
                    this.permitRenewInterval = third.compareTo(MIN_DEFAULT_RENEW_INTERVAL) < 0
                            ? MIN_DEFAULT_RENEW_INTERVAL
                            : third;
                } else {
                    this.permitRenewInterval = third;
                }
            }
            requirePositive(this.permitRenewInterval, "permitRenewInterval");
            if (this.permitRenewInterval.compareTo(this.permitTtl) >= 0) {
                throw JaException.invalidArgument(
                        "permitRenewInterval must be strictly less than permitTtl");
            }
            if (maxTotalConnections < 1) {
                throw JaException.invalidArgument("maxTotalConnections must be at least 1");
            }
            return new RedisOptions(this);
        }
    }
}
