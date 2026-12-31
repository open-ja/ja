/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.web;

import io.github.kongweiguang.ja.agent.delivery.EventDelivery;
import io.github.kongweiguang.ja.spring.autoconfigure.JaAutoConfiguration;
import io.github.kongweiguang.ja.starter.common.properties.JaProperties;
import java.time.Duration;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * Optional Spring MVC auto-configuration adapting core {@link EventDelivery} onto SSE responses.
 *
 * <p>Keeps {@link SseEmitter} isolated from non-web applications while reusing the single shared
 * {@link EventDelivery} bean exposed by {@link JaAutoConfiguration} (or supplied by a host).
 *
 * @author kongweiguang
 */
@AutoConfiguration(after = JaAutoConfiguration.class)
@ConditionalOnClass({SseEmitter.class, EventDelivery.class})
@ConditionalOnBean(EventDelivery.class)
@ConditionalOnProperty(prefix = "ja.agent", name = "enabled", havingValue = "true", matchIfMissing = true)
public class JaWebAutoConfiguration {
    /** Creates the thin SSE bridge bound to the shared {@link EventDelivery}, heartbeat, and max timeout. */
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(AgentSseBridge.class)
    public AgentSseBridge agentSseBridge(
            EventDelivery eventDelivery,
            ObjectProvider<JaProperties> properties) {
        JaProperties bound = properties.getIfAvailable();
        Duration heartbeat = bound == null
                ? AgentSseBridge.DEFAULT_HEARTBEAT_INTERVAL
                : bound.getSse().getHeartbeatInterval();
        Duration maxTimeout = bound == null
                ? AgentSseBridge.DEFAULT_MAX_TIMEOUT
                : bound.getSse().getMaxTimeout();
        return new AgentSseBridge(eventDelivery, heartbeat, maxTimeout);
    }
}
