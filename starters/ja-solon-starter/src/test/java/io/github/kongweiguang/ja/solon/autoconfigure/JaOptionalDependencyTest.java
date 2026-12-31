/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.delivery.EventDelivery;
import io.github.kongweiguang.ja.agent.delivery.wire.AgentEventWireCodec;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.InMemoryAttachmentBlobStore;
import io.github.kongweiguang.ja.solon.JaSolonPlugin;
import io.github.kongweiguang.ja.starter.common.properties.JaProperties;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.noear.solon.core.AppContext;
import org.noear.solon.core.Props;

/**
 * Verifies the Solon starter starts cleanly without optional observability, Micrometer, or SSE
 * jars ({@code SP03}).
 *
 * @author kongweiguang
 */
class JaOptionalDependencyTest {

    /** Hides optional package prefixes and confirms core runtime and delivery assembly succeed. */
    @Test
    void runtimeLoadsWithoutObservabilityMicrometerOrSse() {
        ClassLoader filtered = new FilteringClassLoader(
                getClass().getClassLoader(),
                List.of(
                        "io.github.kongweiguang.ja.observability.",
                        "io.github.kongweiguang.ja.protocol.",
                        "io.github.kongweiguang.ja.store.local.",
                        "io.github.kongweiguang.ja.store.jdbc.",
                        "io.github.kongweiguang.ja.blob.s3.",
                        "software.amazon.awssdk.",
                        "io.opentelemetry.",
                        "io.micrometer.",
                        "org.noear.solon.web.sse."));

        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        AppContext ctx = new AppContext(filtered, props);
        JaSolonPlugin plugin = new JaSolonPlugin();
        plugin.start(ctx);
        ctx.start();
        try {
            assertThat(ctx.getBean(AgentRuntime.class)).isNotNull();
            assertThat(ctx.getBean(EventDelivery.class)).isNotNull();
            assertThat(ctx.getBean(AgentEventWireCodec.class)).isNotNull();
            assertThat(ctx.getBean(JaProperties.class)).isNotNull();
            assertThat(ctx.getBean(AttachmentBlobStore.class))
                    .isInstanceOf(InMemoryAttachmentBlobStore.class);
            assertThat(ctx.getBean(AgentRuntime.class).store())
                    .isInstanceOf(io.github.kongweiguang.ja.agent.store.memory.InMemoryAgentStore.class);
            assertThat(ctx.getBean(AgentRuntime.class).middlewares()).isEmpty();
            ctx.beanForeach((name, wrap) -> assertThat(wrap.clz().getName())
                    .doesNotContain("ObservabilityMiddleware")
                    .doesNotContain("LocalStorageBundle")
                    .doesNotContain("S3AttachmentBlobStore")
                    .doesNotContain("AgentSseBridge")
                    .doesNotContain("ProtocolSseBridge")
                    .doesNotContain("ProtocolAdapterRegistry"));
        } finally {
            ctx.stop();
            plugin.stop();
        }
    }

    private static final class FilteringClassLoader extends ClassLoader {
        private final List<String> hiddenPrefixes;

        FilteringClassLoader(ClassLoader parent, List<String> hiddenPrefixes) {
            super(parent);
            this.hiddenPrefixes = hiddenPrefixes;
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            for (String prefix : hiddenPrefixes) {
                if (name.startsWith(prefix)) {
                    throw new ClassNotFoundException(name);
                }
            }
            return super.loadClass(name, resolve);
        }
    }
}
