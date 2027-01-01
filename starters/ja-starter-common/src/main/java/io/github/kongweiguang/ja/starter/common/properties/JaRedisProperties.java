/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.properties;

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import java.time.Duration;

/**
 * Optional Redis cluster extension settings bound under {@code ja.agent.redis.*}.
 *
 * <p>Kept free of Jedis and {@code ja-redis} types so applications omitting the optional module
 * bind cleanly without linkage errors. {@link #toString()} never exposes credentials and sanitizes
 * URI diagnostics.
 *
 * @author kongweiguang
 */
public class JaRedisProperties {
    /** Default Redis host name. */
    public static final String DEFAULT_HOST = "localhost";
    /** Default Redis server port. */
    public static final int DEFAULT_PORT = 6379;
    /** Default Redis database index. */
    public static final int DEFAULT_DATABASE = 0;
    /** Default Redis key and channel prefix. */
    public static final String DEFAULT_KEY_PREFIX = "ja";
    /** Default Redis TCP connect timeout. */
    public static final Duration DEFAULT_CONNECT_TIMEOUT = Duration.ofSeconds(2L);
    /** Default Redis socket read/write timeout. */
    public static final Duration DEFAULT_SOCKET_TIMEOUT = Duration.ofSeconds(2L);
    /** Default TTL applied to distributed admission permits. */
    public static final Duration DEFAULT_PERMIT_TTL = Duration.ofSeconds(60L);
    /** Default maximum pooled Jedis connections when starter creates a pool. */
    public static final int DEFAULT_MAX_TOTAL_CONNECTIONS = 16;

    private boolean enabled;
    private String uri;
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
    private boolean liveEventsEnabled = true;
    private boolean admissionEnabled = true;

    /** Returns whether optional Redis distributed auto-configuration is enabled. */
    public boolean isEnabled() {
        return enabled;
    }

    /** Sets whether optional Redis distributed auto-configuration is enabled. */
    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    /** Returns the optional Redis connection URI without exposing embedded credentials to JSON. */
    @JsonIgnore
    public String getUri() {
        return uri;
    }

    /** Sets the optional Redis connection URI. */
    public void setUri(String uri) {
        this.uri = uri;
    }

    /** Returns the Redis host name used when {@link #getUri()} is blank. */
    public String getHost() {
        return host;
    }

    /** Sets the Redis host name used when {@link #getUri()} is blank. */
    public void setHost(String host) {
        this.host = host;
    }

    /** Returns the Redis port used when {@link #getUri()} is blank. */
    public int getPort() {
        return port;
    }

    /** Sets the Redis port used when {@link #getUri()} is blank. */
    public void setPort(int port) {
        this.port = port;
    }

    /** Returns the optional Redis password without exposing it to JSON serialization. */
    @JsonIgnore
    public String getPassword() {
        return password;
    }

    /** Sets the optional Redis password. */
    public void setPassword(String password) {
        this.password = password;
    }

    /** Returns the Redis logical database index used when {@link #getUri()} is blank. */
    public int getDatabase() {
        return database;
    }

    /** Sets the Redis logical database index used when {@link #getUri()} is blank. */
    public void setDatabase(int database) {
        this.database = database;
    }

    /** Returns whether TLS is enabled when {@link #getUri()} is blank. */
    public boolean isSsl() {
        return ssl;
    }

    /** Sets whether TLS is enabled when {@link #getUri()} is blank. */
    public void setSsl(boolean ssl) {
        this.ssl = ssl;
    }

    /** Returns the Redis key and pub/sub channel prefix shared by cluster nodes. */
    public String getKeyPrefix() {
        return keyPrefix;
    }

    /** Sets the Redis key and pub/sub channel prefix shared by cluster nodes. */
    public void setKeyPrefix(String keyPrefix) {
        this.keyPrefix = keyPrefix;
    }

    /** Returns the positive Redis TCP connect timeout. */
    public Duration getConnectTimeout() {
        return connectTimeout;
    }

    /** Sets the positive Redis TCP connect timeout. */
    public void setConnectTimeout(Duration connectTimeout) {
        this.connectTimeout = connectTimeout;
    }

    /** Returns the positive Redis socket read/write timeout. */
    public Duration getSocketTimeout() {
        return socketTimeout;
    }

    /** Sets the positive Redis socket read/write timeout. */
    public void setSocketTimeout(Duration socketTimeout) {
        this.socketTimeout = socketTimeout;
    }

    /** Returns the positive TTL applied to distributed admission permits. */
    public Duration getPermitTtl() {
        return permitTtl;
    }

    /** Sets the positive TTL applied to distributed admission permits. */
    public void setPermitTtl(Duration permitTtl) {
        this.permitTtl = permitTtl;
    }

    /** Returns the optional renewal interval for distributed admission permits ({@code null} uses 1/3 TTL). */
    public Duration getPermitRenewInterval() {
        return permitRenewInterval;
    }

    /** Sets the optional positive renewal interval for distributed admission permits. */
    public void setPermitRenewInterval(Duration permitRenewInterval) {
        this.permitRenewInterval = permitRenewInterval;
    }

    /** Returns the maximum number of pooled Jedis connections when starter creates a pool. */
    public int getMaxTotalConnections() {
        return maxTotalConnections;
    }

    /** Sets the maximum number of pooled Jedis connections when starter creates a pool. */
    public void setMaxTotalConnections(int maxTotalConnections) {
        this.maxTotalConnections = maxTotalConnections;
    }

    /** Returns whether {@code RedisLiveEventChannel} auto-configuration is enabled. */
    public boolean isLiveEventsEnabled() {
        return liveEventsEnabled;
    }

    /** Sets whether {@code RedisLiveEventChannel} auto-configuration is enabled. */
    public void setLiveEventsEnabled(boolean liveEventsEnabled) {
        this.liveEventsEnabled = liveEventsEnabled;
    }

    /** Returns whether {@code RedisExecutionAdmission} auto-configuration is enabled. */
    public boolean isAdmissionEnabled() {
        return admissionEnabled;
    }

    /** Sets whether {@code RedisExecutionAdmission} auto-configuration is enabled. */
    public void setAdmissionEnabled(boolean admissionEnabled) {
        this.admissionEnabled = admissionEnabled;
    }

    /** Returns a diagnostic summary with password redacted and URI sanitized. */
    @Override
    public String toString() {
        String sanitizedUri = uri == null || uri.isBlank()
                ? null
                : SensitiveDataSanitizer.sanitize(uri);
        return "JaRedisProperties(enabled=" + enabled
                + ", uri=" + sanitizedUri
                + ", host=" + host
                + ", port=" + port
                + ", password=" + redactSecret(password)
                + ", database=" + database
                + ", ssl=" + ssl
                + ", keyPrefix=" + keyPrefix
                + ", connectTimeout=" + connectTimeout
                + ", socketTimeout=" + socketTimeout
                + ", permitTtl=" + permitTtl
                + ", permitRenewInterval=" + permitRenewInterval
                + ", maxTotalConnections=" + maxTotalConnections
                + ", liveEventsEnabled=" + liveEventsEnabled
                + ", admissionEnabled=" + admissionEnabled
                + ")";
    }

    /** Masks non-blank credentials while distinguishing unset values cleanly. */
    private static String redactSecret(String value) {
        return value == null || value.isBlank() ? "<empty>" : "<redacted>";
    }
}
