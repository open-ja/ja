/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.mcp.transport;

import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.util.Map;

/**
 * Minimal request/notification port shared by MCP protocol operations and their wire transports.
 *
 * <p>Implementations return a correlated, validated JSON-RPC response envelope. Keeping this port
 * separate from the protocol operations lets HTTP and stdio reuse the same MCP semantics without
 * sharing transport lifecycle state.
 *
 * @author kongweiguang
 */
interface McpExchange {
    /** Sends one request and returns its validated response envelope. */
    Map<String, Object> request(
            String method, Map<String, Object> params, CancellationToken cancellation);

    /** Sends one notification without waiting for a response envelope. */
    void notify(String method, Map<String, Object> params, CancellationToken cancellation);
}
