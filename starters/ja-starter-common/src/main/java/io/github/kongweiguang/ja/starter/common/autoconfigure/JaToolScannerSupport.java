/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.autoconfigure;

import io.github.kongweiguang.ja.agent.tool.JaTool;
import java.lang.reflect.Method;

/**
 * Shared annotation boundary check used by Spring Boot and Solon {@code JaToolBeanScanner}
 * implementations.
 *
 * @author kongweiguang
 */
public final class JaToolScannerSupport {
    private JaToolScannerSupport() {
    }

    /** Checks the same public-method {@link JaTool} boundary used by the core reflective registrar. */
    public static boolean hasJaToolMethods(Class<?> type) {
        for (Method method : type.getMethods()) {
            if (method.getAnnotation(JaTool.class) != null) {
                return true;
            }
        }
        return false;
    }
}
