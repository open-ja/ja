/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.mcp;

/**
 * Immutable advisory hint metadata advertised on an MCP tool descriptor.
 *
 * <p>Per the MCP specification, every annotation field is an untrusted server-supplied hint rather
 * than a security guarantee. Adapters keep approval and read-only policies fail-closed unless the
 * operator explicitly opts in via {@link McpServerConfig#trustReadOnlyAnnotations()}.
 *
 * @author kongweiguang
 * @param title optional human-readable display title; blank values normalize to {@code null}
 * @param readOnlyHint optional hint indicating the tool does not modify its environment
 * @param destructiveHint optional hint indicating the tool may perform destructive updates
 * @param idempotentHint optional hint indicating repeated calls with identical arguments have no
 *     additional effect
 * @param openWorldHint optional hint indicating the tool interacts with external entities outside a
 *     closed domain
 */
public record McpToolAnnotations(
        String title,
        Boolean readOnlyHint,
        Boolean destructiveHint,
        Boolean idempotentHint,
        Boolean openWorldHint) {
    /** Shared all-null singleton used when a server omits tool annotations. */
    public static final McpToolAnnotations EMPTY =
            new McpToolAnnotations(null, null, null, null, null);

    /** Normalizes blank display titles to {@code null} while keeping hint flags tri-state. */
    public McpToolAnnotations {
        title = title == null || title.isBlank() ? null : title.trim();
    }

    /** Returns the shared all-null singleton used when a server omits tool annotations. */
    public static McpToolAnnotations empty() {
        return EMPTY;
    }

    /** Returns {@code true} when every advisory annotation field is absent. */
    public boolean isEmpty() {
        return title == null
                && readOnlyHint == null
                && destructiveHint == null
                && idempotentHint == null
                && openWorldHint == null;
    }
}
