/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.properties;

import io.github.kongweiguang.ja.ai.http.OkHttpTransportOptions;
import java.time.Duration;

/**
 * OkHttp provider transport timeout, dispatcher, and connection-pool settings.
 *
 * @author kongweiguang
 */
public class JaHttpPropertiesBase {
    private Duration connectTimeout = OkHttpTransportOptions.DEFAULT_CONNECT_TIMEOUT;
    private Duration readTimeout = OkHttpTransportOptions.DEFAULT_READ_TIMEOUT;
    private Duration writeTimeout = OkHttpTransportOptions.DEFAULT_WRITE_TIMEOUT;
    private Duration callTimeout;
    private int maxRequests = OkHttpTransportOptions.DEFAULT_MAX_REQUESTS;
    private int maxRequestsPerHost = OkHttpTransportOptions.DEFAULT_MAX_REQUESTS_PER_HOST;
    private int maxIdleConnections = OkHttpTransportOptions.DEFAULT_MAX_IDLE_CONNECTIONS;
    private Duration keepAliveDuration = OkHttpTransportOptions.DEFAULT_KEEP_ALIVE_DURATION;

    /** Builds an immutable validated {@link OkHttpTransportOptions} snapshot. */
    public OkHttpTransportOptions toTransportOptions() {
        return new OkHttpTransportOptions(
                connectTimeout,
                readTimeout,
                writeTimeout,
                callTimeout,
                maxRequests,
                maxRequestsPerHost,
                maxIdleConnections,
                keepAliveDuration);
    }

    /** Returns the TCP/TLS connect timeout. */
    public Duration getConnectTimeout() {
        return connectTimeout;
    }

    /** Sets the TCP/TLS connect timeout. */
    public void setConnectTimeout(Duration connectTimeout) {
        this.connectTimeout = connectTimeout;
    }

    /** Returns the socket read timeout. */
    public Duration getReadTimeout() {
        return readTimeout;
    }

    /** Sets the socket read timeout. */
    public void setReadTimeout(Duration readTimeout) {
        this.readTimeout = readTimeout;
    }

    /** Returns the socket write timeout. */
    public Duration getWriteTimeout() {
        return writeTimeout;
    }

    /** Sets the socket write timeout. */
    public void setWriteTimeout(Duration writeTimeout) {
        this.writeTimeout = writeTimeout;
    }

    /** Returns the optional overall call timeout, or {@code null} when uncapped. */
    public Duration getCallTimeout() {
        return callTimeout;
    }

    /** Sets the optional overall call timeout ({@code null} disables it). */
    public void setCallTimeout(Duration callTimeout) {
        this.callTimeout = callTimeout;
    }

    /** Returns the maximum total concurrent dispatcher requests. */
    public int getMaxRequests() {
        return maxRequests;
    }

    /** Sets the maximum total concurrent dispatcher requests. */
    public void setMaxRequests(int maxRequests) {
        this.maxRequests = maxRequests;
    }

    /** Returns the maximum concurrent dispatcher requests per host. */
    public int getMaxRequestsPerHost() {
        return maxRequestsPerHost;
    }

    /** Sets the maximum concurrent dispatcher requests per host. */
    public void setMaxRequestsPerHost(int maxRequestsPerHost) {
        this.maxRequestsPerHost = maxRequestsPerHost;
    }

    /** Returns the maximum idle pooled connections. */
    public int getMaxIdleConnections() {
        return maxIdleConnections;
    }

    /** Sets the maximum idle pooled connections. */
    public void setMaxIdleConnections(int maxIdleConnections) {
        this.maxIdleConnections = maxIdleConnections;
    }

    /** Returns the idle connection keep-alive duration. */
    public Duration getKeepAliveDuration() {
        return keepAliveDuration;
    }

    /** Sets the idle connection keep-alive duration. */
    public void setKeepAliveDuration(Duration keepAliveDuration) {
        this.keepAliveDuration = keepAliveDuration;
    }
}
