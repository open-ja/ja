/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.suspension;

import io.github.kongweiguang.ja.ai.json.JsonMaps;
import java.util.Map;
import java.util.Objects;

/**
 * Structured user response answering an {@link InputRequest}.
 *
 * @author kongweiguang
 * @param values validated JSON object containing the submitted form values
 */
public record InputSubmission(Map<String, Object> values) implements SuspensionAnswer {
    /** Rejects a missing submission payload. */
    public InputSubmission {
        values = JsonMaps.copyObject(Objects.requireNonNull(values, "values"));
    }

    /** Returns {@link SuspensionKind#USER_INPUT}. */
    @Override
    public SuspensionKind kind() {
        return SuspensionKind.USER_INPUT;
    }
}
