/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.properties;

/**
 * Tool output projection and offloading settings bound under {@code ja.agent.tool-output.*}.
 *
 * @author kongweiguang
 */
public class JaToolOutputProperties
        extends io.github.kongweiguang.ja.starter.common.properties.JaToolOutputPropertiesBase {
    private final OffloadProperties offload = new OffloadProperties();

    /** Returns oversized tool-output offloading and preview settings. */
    @Override
    public OffloadProperties getOffload() {
        return offload;
    }
}
