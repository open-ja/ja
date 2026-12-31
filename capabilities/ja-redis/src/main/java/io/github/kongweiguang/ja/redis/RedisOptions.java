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

    public static Builder builder() {
        return new Builder();
    }

    public static RedisOptions defaults() {
        return DEFAULTS;
    }

    public URI uri() {
        return uri;
    }

    public String host() {
        return host;
    }

    public int port() {
        return port;
    }

    public String password() {
        return password;
    }

    public int database() {
        return database;
    }

    public boolean ssl() {
        return ssl;
    }

    public String keyPrefix() {
        return keyPrefix;
    }

    public Duration connectTimeout() {
        return connectTimeout;
    }

    public Duration socketTimeout() {
        return socketTimeout;
    }

    public Duration permitTtl() {
        return permitTtl;
    }

    public Duration permitRenewInterval() {
        return permitRenewInterval;
    }

    public int maxTotalConnections() {
        return maxTotalConnections;
    }

    /**
     * Builds a new {@link JedisPool} funneling both URI and host/port settings through
     * {@link DefaultJedisClientConfig}; URI {@code /db} wins when present.
     */
    public JedisPool createPool() {
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(maxTotalConnections);
        poolConfig.setMaxIdle(maxTotalConnections);
        poolConfig.setMaxWait(connectTimeout);
        DefaultJedisClientConfig.Builder clientConfig = DefaultJedisClientConfig.builder()
                .connectionTimeoutMillis(toTimeoutMillis(connectTimeout))
                .socketTimeoutMillis(toTimeoutMillis(socketTimeout));
        String targetHost = host;
        int targetPort = port;
        boolean targetSsl = ssl;
        int targetDatabase = database;
        if (uri != null) {
            targetHost = uri.getHost();
            targetPort = uri.getPort() == -1 ? DEFAULT_PORT : uri.getPort();
            targetSsl = "rediss".equalsIgnoreCase(uri.getScheme());
            targetDatabase = parseUriDatabase(uri, database);
            applyUriUserInfo(uri, clientConfig);
        }
        if (password != null && !password.isEmpty()) {
            clientConfig.password(password);
        }
        clientConfig.database(targetDatabase).ssl(targetSsl);
        return new JedisPool(poolConfig, new HostAndPort(targetHost, targetPort), clientConfig.build());
    }

    private static void applyUriUserInfo(URI target, DefaultJedisClientConfig.Builder clientConfig) {
        String userInfo = target.getUserInfo();
        if (userInfo == null || userInfo.isEmpty()) {
            return;
        }
        int colonIndex = userInfo.indexOf(':');
        if (colonIndex < 0) {
            clientConfig.user(userInfo);
            return;
        }
        String uriUser = userInfo.substring(0, colonIndex);
        String uriPassword = userInfo.substring(colonIndex + 1);
        if (!uriUser.isEmpty()) {
            clientConfig.user(uriUser);
        }
        if (!uriPassword.isEmpty()) {
            clientConfig.password(uriPassword);
        }
    }

    @Override
    public String toString() {
        return "RedisOptions{uri=" + redactUri(uri)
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
                + ", maxTotalConnections=" + maxTotalConnections + '}';
    }

    private static int toTimeoutMillis(Duration duration) {
        try {
            long millis = duration.toMillis();
            return millis <= 0L ? 1 : (int) Math.min(Integer.MAX_VALUE, millis);
        } catch (ArithmeticException overflow) {
            return Integer.MAX_VALUE;
        }
    }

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

    private static String redactUri(URI target) {
        if (target == null) {
            return "null";
        }
        String rawUserInfo = target.getRawUserInfo();
        if (rawUserInfo == null || rawUserInfo.isEmpty()) {
            return target.toString();
        }
        String rawAuthority = target.getRawAuthority();
        String hostAndPort = rawAuthority == null ? "" : rawAuthority.substring(rawAuthority.indexOf('@') + 1);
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

    private static void validateUri(URI uri, int database, String password) {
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
        if (rawUserInfo != null && !rawUserInfo.isEmpty() && password != null && !password.isEmpty()) {
            throw JaException.invalidArgument("Cannot specify both Redis URI userinfo and separate password");
        }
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

        public Builder uri(URI uri) {
            this.uri = uri;
            return this;
        }

        public Builder host(String host) {
            this.host = host;
            return this;
        }

        public Builder port(int port) {
            this.port = port;
            return this;
        }

        public Builder password(String password) {
            this.password = password;
            return this;
        }

        public Builder database(int database) {
            this.database = database;
            return this;
        }

        public Builder ssl(boolean ssl) {
            this.ssl = ssl;
            return this;
        }

        public Builder keyPrefix(String keyPrefix) {
            this.keyPrefix = keyPrefix;
            return this;
        }

        public Builder connectTimeout(Duration connectTimeout) {
            this.connectTimeout = connectTimeout;
            return this;
        }

        public Builder socketTimeout(Duration socketTimeout) {
            this.socketTimeout = socketTimeout;
            return this;
        }

        public Builder permitTtl(Duration permitTtl) {
            this.permitTtl = permitTtl;
            return this;
        }

        public Builder permitRenewInterval(Duration permitRenewInterval) {
            this.permitRenewInterval = permitRenewInterval;
            return this;
        }

        public Builder maxTotalConnections(int maxTotalConnections) {
            this.maxTotalConnections = maxTotalConnections;
            return this;
        }

        /** Validates every field and constructs an immutable {@link RedisOptions} snapshot. */
        public RedisOptions build() {
            if (uri != null) {
                validateUri(uri, database, password);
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
                this.permitRenewInterval = MIN_DEFAULT_RENEW_INTERVAL.compareTo(this.permitTtl) < 0
                        && third.compareTo(MIN_DEFAULT_RENEW_INTERVAL) < 0
                        ? MIN_DEFAULT_RENEW_INTERVAL
                        : third;
            }
            requirePositive(this.permitRenewInterval, "permitRenewInterval");
            if (this.permitRenewInterval.compareTo(this.permitTtl) >= 0) {
                throw JaException.invalidArgument("permitRenewInterval must be strictly less than permitTtl");
            }
            if (maxTotalConnections < 1) {
                throw JaException.invalidArgument("maxTotalConnections must be at least 1");
            }
            return new RedisOptions(this);
        }
    }
}
