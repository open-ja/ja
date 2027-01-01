/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.tool.JaTool;
import io.github.kongweiguang.ja.solon.autoconfigure.JaAutoConfiguration;
import io.github.kongweiguang.ja.solon.autoconfigure.JaProtocolAutoConfiguration;
import io.github.kongweiguang.ja.solon.autoconfigure.JaToolBeanScanner;
import io.github.kongweiguang.ja.solon.web.JaWebAutoConfiguration;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.atomic.AtomicBoolean;
import org.noear.solon.core.AppContext;
import org.noear.solon.core.Constants;
import org.noear.solon.core.Lifecycle;
import org.noear.solon.core.Plugin;
import org.noear.solon.core.util.ClassUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Solon SPI plugin that auto-configures the Ja agent runtime, {@link JaTool} bean scanning,
 * optional Micrometer observability, and optional reconnectable Solon SSE support.
 *
 * <p>Core runtime assembly runs at {@link Constants#LF_IDX_PLUGIN_BEAN_BUILD} so user
 * {@code @Component} and {@code @Bean} registrations take precedence while downstream {@code @Inject}
 * fields and user lifecycles see the assembled runtime.
 *
 * @author kongweiguang
 */
public class JaSolonPlugin implements Plugin {
    private static final Logger LOG = LoggerFactory.getLogger(JaSolonPlugin.class);
    private static final Duration DEFAULT_DRAIN_TIMEOUT = Duration.ofSeconds(10L);
    private static final String SSE_EMITTER_CLASS = "org.noear.solon.web.sse.SseEmitter";
    private static final String PROTOCOL_ADAPTER_CLASS =
            "io.github.kongweiguang.ja.protocol.ProtocolAdapter";

    private final Object closeLock = new Object();
    private final Deque<AutoCloseable> ownedCloseables = new ArrayDeque<>();
    private final AtomicBoolean drained = new AtomicBoolean();
    private volatile AppContext appContext;

    /** Registers the {@link JaTool} extractor and schedules conditional assembly for container start. */
    @Override
    public void start(AppContext context) {
        this.appContext = context;
        if (!context.cfg().getBool("ja.agent.enabled", true)) {
            return;
        }
        JaToolBeanScanner scanner = context.getBean(JaToolBeanScanner.class);
        if (scanner == null) {
            scanner = new JaToolBeanScanner();
            context.wrapAndPut(JaToolBeanScanner.class, scanner);
        }
        JaToolBeanScanner activeScanner = scanner;
        context.beanExtractorAdd(JaTool.class, (wrap, method, annotation) -> activeScanner.scanBeanWrap(wrap));

        context.lifecycle(Constants.LF_IDX_PLUGIN_BEAN_BUILD, new Lifecycle() {
            @Override
            public void start() {
                JaAutoConfiguration.initialize(context, ownedCloseables);
                registerOptionalWeb(context);
                registerOptionalProtocol(context);
            }

            @Override
            public void preStop() {
                drainRuntime();
            }

            @Override
            public void stop() {
                drainRuntime();
                closeOwned();
            }
        });
    }

    /** Drains active runs gracefully before Solon tears down stores and SSE emitters. */
    @Override
    public void preStop() {
        drainRuntime();
    }

    /** Closes starter-owned resources in reverse creation order if not already closed. */
    @Override
    public void stop() {
        drainRuntime();
        closeOwned();
    }

    private void drainRuntime() {
        if (!drained.compareAndSet(false, true)) {
            return;
        }
        AppContext ctx = appContext;
        if (ctx == null) {
            return;
        }
        try {
            AgentRuntime runtime = ctx.getBean(AgentRuntime.class);
            if (runtime != null) {
                runtime.drain(DEFAULT_DRAIN_TIMEOUT);
            }
        } catch (RuntimeException error) {
            LOG.warn("Failed to drain Ja AgentRuntime during Solon shutdown", error);
        }
    }

    /** Delegates to optional SSE registration only when {@code solon-web-sse} is loadable. */
    private void registerOptionalWeb(AppContext context) {
        if (ClassUtil.loadClass(context.getClassLoader(), SSE_EMITTER_CLASS) == null) {
            return;
        }
        JaWebAutoConfiguration.registerIfApplicable(context, ownedCloseables);
    }

    /** Delegates to optional protocol registration only when {@code ja-protocol} is loadable. */
    private void registerOptionalProtocol(AppContext context) {
        if (ClassUtil.loadClass(context.getClassLoader(), PROTOCOL_ADAPTER_CLASS) == null) {
            return;
        }
        JaProtocolAutoConfiguration.registerIfApplicable(context);
    }

    /** Idempotently closes starter-owned closeables in LIFO order while isolating individual errors. */
    private void closeOwned() {
        Deque<AutoCloseable> toClose;
        synchronized (closeLock) {
            if (ownedCloseables.isEmpty()) {
                return;
            }
            toClose = new ArrayDeque<>(ownedCloseables);
            ownedCloseables.clear();
        }
        while (!toClose.isEmpty()) {
            AutoCloseable resource = toClose.pop();
            try {
                resource.close();
            } catch (Exception error) {
                LOG.warn("Failed to close Ja Solon starter resource {}",
                        resource.getClass().getSimpleName(), error);
            }
        }
    }
}
