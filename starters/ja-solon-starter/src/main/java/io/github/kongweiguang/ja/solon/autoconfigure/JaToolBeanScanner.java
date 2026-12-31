/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.autoconfigure;

import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.JaTool;
import io.github.kongweiguang.ja.agent.tool.Tools;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.noear.solon.core.AppContext;
import org.noear.solon.core.BeanWrap;

/**
 * Discovers Solon beans declaring {@link JaTool} methods and adapts them through the core tool
 * scanner.
 *
 * <p>The bean instance returned by {@link BeanWrap#get()} is scanned first so Solon proxy
 * interceptors remain intact. For singleton proxies whose generated subclass lost method
 * annotations, the scanner falls back to {@link BeanWrap#raw()}. Non-singleton proxies are never
 * unwrapped to capture target objects indefinitely.
 *
 * @author kongweiguang
 */
public final class JaToolBeanScanner {
    private final Object lock = new Object();
    private final Map<String, List<AgentTool>> toolsByBean = new LinkedHashMap<>();
    private final Map<Object, List<AgentTool>> toolsByIdentity = new IdentityHashMap<>();
    private final List<List<AgentTool>> orderedTools = new ArrayList<>();

    /**
     * Scans all beans currently registered in the Solon {@link AppContext}.
     *
     * <p>Covers beans registered programmatically via {@code wrapAndPut} or {@code @Bean} methods
     * that did not trigger the {@link JaTool} bean extractor hook directly.
     *
     * @param context owning Solon application context
     */
    public void scan(AppContext context) {
        Objects.requireNonNull(context, "context");
        context.beanForeach((name, wrap) -> scanBeanWrap(wrap, name));
    }

    /**
     * Scans a single {@link BeanWrap} without replacing the bean instance in the container.
     *
     * @param wrap Solon bean wrapper
     * @return immutable list of tools discovered from this wrapper
     */
    public List<AgentTool> scanBeanWrap(BeanWrap wrap) {
        Objects.requireNonNull(wrap, "wrap");
        return scanBeanWrap(wrap, wrapKey(wrap));
    }

    /** Scans a bean wrapper using object identity for singletons to prevent hash collisions. */
    private List<AgentTool> scanBeanWrap(BeanWrap wrap, String preferredKey) {
        Class<?> targetClass = wrap.rawClz() != null ? wrap.rawClz() : wrap.clz();
        if (targetClass == null || isInfrastructureType(targetClass) || !hasJaToolMethods(targetClass)) {
            return List.of();
        }
        Object identity = wrap.singleton() ? wrap.get(true) : wrap.raw();
        synchronized (lock) {
            if (identity != null) {
                List<AgentTool> existingById = toolsByIdentity.get(identity);
                if (existingById != null) {
                    return existingById;
                }
            }
            String key = wrap.name() != null && !wrap.name().isBlank()
                    ? "name:" + wrap.name()
                    : preferredKey;
            if (identity == null) {
                List<AgentTool> existing = toolsByBean.get(key);
                if (existing != null) {
                    return existing;
                }
            }
            Object bean = wrap.get();
            if (bean == null) {
                return record(identity, identity == null ? key : null, List.of());
            }
            List<AgentTool> scanned = Tools.fromObject(bean);
            Object unproxied = wrap.singleton() ? wrap.get(true) : null;
            if (scanned.isEmpty() && unproxied != null && unproxied != bean) {
                scanned = Tools.fromObject(unproxied);
            }
            if (scanned.isEmpty() && wrap.proxy() != null && !wrap.singleton()) {
                // Do not capture non-singleton target objects or register an empty proxy.
                return record(identity, identity == null ? key : null, List.of());
            }
            return record(identity, identity == null ? key : null, List.copyOf(scanned));
        }
    }

    /** Scans one object directly using reference identity instead of 32-bit hash codes. */
    public List<AgentTool> scan(Object bean) {
        Objects.requireNonNull(bean, "bean");
        synchronized (lock) {
            List<AgentTool> existing = toolsByIdentity.get(bean);
            if (existing != null) {
                return existing;
            }
            Class<?> targetClass = bean.getClass();
            if (isInfrastructureType(targetClass) || !hasJaToolMethods(targetClass)) {
                return record(bean, null, List.of());
            }
            List<AgentTool> scanned = Tools.fromObject(bean);
            if (scanned.isEmpty() && Proxy.isProxyClass(targetClass)) {
                return record(bean, null, List.of());
            }
            return record(bean, null, List.copyOf(scanned));
        }
    }

    /**
     * Scans and records one object directly under the given deduplication key.
     *
     * @param bean target object or JDK proxy
     * @param beanName stable bean key
     * @return immutable list of discovered tools
     */
    public List<AgentTool> scanBean(Object bean, String beanName) {
        Objects.requireNonNull(bean, "bean");
        Objects.requireNonNull(beanName, "beanName");
        synchronized (lock) {
            List<AgentTool> existing = toolsByBean.get(beanName);
            if (existing != null) {
                return existing;
            }
            Class<?> targetClass = bean.getClass();
            if (isInfrastructureType(targetClass) || !hasJaToolMethods(targetClass)) {
                return record(null, beanName, List.of());
            }
            List<AgentTool> scanned = Tools.fromObject(bean);
            if (scanned.isEmpty() && Proxy.isProxyClass(targetClass)) {
                return record(null, beanName, List.of());
            }
            return record(null, beanName, List.copyOf(scanned));
        }
    }

    /** Returns a stable snapshot of all discovered tools in discovery order. */
    public List<AgentTool> tools() {
        synchronized (lock) {
            List<AgentTool> tools = new ArrayList<>();
            orderedTools.forEach(tools::addAll);
            return List.copyOf(tools);
        }
    }

    private List<AgentTool> record(Object identity, String key, List<AgentTool> tools) {
        if (identity != null) {
            toolsByIdentity.put(identity, tools);
        }
        if (key != null) {
            toolsByBean.put(key, tools);
        }
        if (!tools.isEmpty()) {
            orderedTools.add(tools);
        }
        return tools;
    }

    /** Produces a fallback key for wrappers registered only by type. */
    private static String wrapKey(BeanWrap wrap) {
        if (wrap.name() != null && !wrap.name().isBlank()) {
            return "name:" + wrap.name();
        }
        return "wrap:" + System.identityHashCode(wrap);
    }

    /** Checks the same public-method boundary used by the core reflective registrar. */
    private static boolean hasJaToolMethods(Class<?> type) {
        for (Method method : type.getMethods()) {
            if (method.getAnnotation(JaTool.class) != null) {
                return true;
            }
        }
        return false;
    }

    /** Skips Solon, Apache, and starter infrastructure classes while discovering application tools. */
    private static boolean isInfrastructureType(Class<?> type) {
        String name = type.getName();
        return name.startsWith("org.noear.solon.")
                || name.startsWith("org.apache.")
                || name.equals(JaToolBeanScanner.class.getName())
                || name.equals(JaAutoConfiguration.class.getName())
                || name.equals("io.github.kongweiguang.ja.solon.JaSolonPlugin")
                || name.equals("io.github.kongweiguang.ja.solon.autoconfigure.JaObservabilityAutoConfiguration")
                || name.equals("io.github.kongweiguang.ja.solon.web.JaWebAutoConfiguration");
    }
}
