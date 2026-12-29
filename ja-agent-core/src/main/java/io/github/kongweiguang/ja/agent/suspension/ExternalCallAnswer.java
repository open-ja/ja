/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.suspension;

import io.github.kongweiguang.ja.agent.tool.ToolResult;
import java.util.Objects;

/**
 * External client or remote worker outcome answering an {@link ExternalCallRequest}.
 *
 * @author kongweiguang
 * @param result finalized tool result produced externally (content, details, error, or terminate flag)
 */
public record ExternalCallAnswer(ToolResult result) implements SuspensionAnswer {
    /** Rejects a null tool result at the domain boundary. */
    public ExternalCallAnswer {
        Objects.requireNonNull(result, "result");
    }

    /** Returns {@link SuspensionKind#EXTERNAL_CALL}. */
    @Override
    public SuspensionKind kind() {
        return SuspensionKind.EXTERNAL_CALL;
    }
}
