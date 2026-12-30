/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.mcp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import java.net.URI;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link McpToolAnnotations}, {@link McpToolDescriptor} annotation normalization,
 * and {@link McpServerConfig} deferral and annotation-trust policies.
 *
 * @author kongweiguang
 */
class McpToolAnnotationsTest {
    /** Verifies {@code empty()} returns the shared all-null singleton and blank titles normalize. */
    @Test
    void annotationsEmptySingletonAndBlankTitleNormalization() {
        McpToolAnnotations empty = McpToolAnnotations.empty();
        assertSame(McpToolAnnotations.EMPTY, empty);
        assertSame(empty, McpToolAnnotations.empty());
        assertTrue(empty.isEmpty());
        assertNull(empty.title());
        assertNull(empty.readOnlyHint());
        assertNull(empty.destructiveHint());
        assertNull(empty.idempotentHint());
        assertNull(empty.openWorldHint());

        McpToolAnnotations blankTitle = new McpToolAnnotations("   ", null, null, null, null);
        assertNull(blankTitle.title());
        assertTrue(blankTitle.isEmpty());
        assertEquals(empty, blankTitle);

        McpToolAnnotations trimmedTitle = new McpToolAnnotations("  Query Orders  ", null, null, null, null);
        assertEquals("Query Orders", trimmedTitle.title());
        assertFalse(trimmedTitle.isEmpty());

        assertFalse(new McpToolAnnotations(null, Boolean.FALSE, null, null, null).isEmpty());
        assertFalse(new McpToolAnnotations(null, null, Boolean.FALSE, null, null).isEmpty());
        assertFalse(new McpToolAnnotations(null, null, null, Boolean.FALSE, null).isEmpty());
        assertFalse(new McpToolAnnotations(null, null, null, null, Boolean.FALSE).isEmpty());
    }

    /** Verifies {@link McpToolDescriptor} normalizes null annotations and retains provided hints. */
    @Test
    void toolDescriptorNormalizesNullAnnotationsAndPreservesHints() {
        McpToolDescriptor omitted = new McpToolDescriptor("list_orders", "List orders", JsonObject.empty(), null);
        assertSame(McpToolAnnotations.empty(), omitted.annotations());
        assertTrue(omitted.annotations().isEmpty());

        McpToolAnnotations annotations = new McpToolAnnotations(
                "List Orders", Boolean.TRUE, Boolean.FALSE, Boolean.TRUE, Boolean.FALSE);
        McpToolDescriptor annotated = new McpToolDescriptor(
                "list_orders", "List orders", JsonObject.empty(), annotations);
        assertEquals(annotations, annotated.annotations());
        assertEquals("List Orders", annotated.annotations().title());
        assertEquals(Boolean.TRUE, annotated.annotations().readOnlyHint());
        assertEquals(Boolean.FALSE, annotated.annotations().destructiveHint());
        assertEquals(Boolean.TRUE, annotated.annotations().idempotentHint());
        assertEquals(Boolean.FALSE, annotated.annotations().openWorldHint());
    }

    /** Verifies fail-closed defaults on HTTP, stdio, and builder-created server configs. */
    @Test
    void serverConfigDefaultsAreFailClosedAndEager() {
        URI endpoint = URI.create("https://mcp.example.com/rpc");
        McpServerConfig http = McpServerConfig.http("crm", endpoint);
        assertEquals("crm", http.id());
        assertEquals(endpoint, http.endpoint());
        assertTrue(http.headers().isEmpty());
        assertEquals(McpServerConfig.DEFAULT_TIMEOUT, http.timeout());
        assertTrue(http.requiresApproval());
        assertNull(http.toolPrefix());
        assertFalse(http.includeUserInSessionScope());
        assertFalse(http.deferTools());
        assertFalse(http.trustReadOnlyAnnotations());

        McpServerConfig stdio = McpServerConfig.stdio("local-fs");
        assertEquals("stdio:local-fs", stdio.endpoint().toString());
        assertEquals(McpServerConfig.DEFAULT_TIMEOUT, stdio.timeout());
        assertTrue(stdio.requiresApproval());
        assertFalse(stdio.includeUserInSessionScope());
        assertFalse(stdio.deferTools());
        assertFalse(stdio.trustReadOnlyAnnotations());

        McpServerConfig stdioFromBuilder = McpServerConfig.stdioBuilder("local-fs")
                .timeout(Duration.ofSeconds(10L))
                .requiresApproval(false)
                .toolPrefix("fs")
                .deferTools(true)
                .trustReadOnlyAnnotations(true)
                .build();
        assertEquals("stdio:local-fs", stdioFromBuilder.endpoint().toString());
        assertEquals(Duration.ofSeconds(10L), stdioFromBuilder.timeout());
        assertFalse(stdioFromBuilder.requiresApproval());
        assertEquals("fs", stdioFromBuilder.toolPrefix());
        assertTrue(stdioFromBuilder.deferTools());
        assertTrue(stdioFromBuilder.trustReadOnlyAnnotations());

        JaException blankStdio = assertThrows(JaException.class, () -> McpServerConfig.stdioBuilder(" "));
        assertEquals(JaErrorCode.INVALID_ARGUMENT, blankStdio.errorCode());
    }

    /** Verifies fluent withers, {@code toBuilder()}, defensive copies, and secret redaction. */
    @Test
    void serverConfigWithersPreserveAllFieldsAndKeepRedaction() {
        Map<String, String> mutableHeaders = new LinkedHashMap<>();
        mutableHeaders.put("Authorization", "Bearer sk-secret-token");
        mutableHeaders.put("X-Tenant", "acme");

        McpServerConfig base = McpServerConfig.builder(
                        "billing",
                        URI.create("https://svc:uri-pass@mcp.example.com/rpc?apiKey=secret-query#frag"))
                .headers(mutableHeaders)
                .timeout(Duration.ofSeconds(12L))
                .requiresApproval(false)
                .toolPrefix("  bill_ ")
                .includeUserInSessionScope(true)
                .build();
        mutableHeaders.put("Authorization", "mutated");

        assertFalse(base.deferTools());
        assertFalse(base.trustReadOnlyAnnotations());
        assertEquals("Bearer sk-secret-token", base.headers().get("Authorization"));
        assertEquals("bill_", base.toolPrefix());

        McpServerConfig deferred = base.withDeferTools(true);
        assertNotSame(base, deferred);
        assertFalse(base.deferTools());
        assertTrue(deferred.deferTools());
        assertFalse(deferred.trustReadOnlyAnnotations());
        assertEquals(base.id(), deferred.id());
        assertEquals(base.endpoint(), deferred.endpoint());
        assertEquals(base.headers(), deferred.headers());
        assertEquals(base.timeout(), deferred.timeout());
        assertEquals(base.requiresApproval(), deferred.requiresApproval());
        assertEquals(base.toolPrefix(), deferred.toolPrefix());
        assertEquals(base.includeUserInSessionScope(), deferred.includeUserInSessionScope());

        McpServerConfig trusted = deferred.withTrustReadOnlyAnnotations(true);
        assertFalse(deferred.trustReadOnlyAnnotations());
        assertTrue(trusted.deferTools());
        assertTrue(trusted.trustReadOnlyAnnotations());
        assertEquals(base.id(), trusted.id());
        assertEquals(base.endpoint(), trusted.endpoint());
        assertEquals(base.headers(), trusted.headers());
        assertEquals(base.timeout(), trusted.timeout());
        assertEquals(base.requiresApproval(), trusted.requiresApproval());
        assertEquals(base.toolPrefix(), trusted.toolPrefix());
        assertEquals(base.includeUserInSessionScope(), trusted.includeUserInSessionScope());

        assertEquals(trusted, trusted.toBuilder().build());

        String rendered = trusted.toString();
        assertTrue(rendered.contains("Authorization"));
        assertTrue(rendered.contains("X-Tenant"));
        assertTrue(rendered.contains("deferTools=true"));
        assertTrue(rendered.contains("trustReadOnlyAnnotations=true"));
        assertTrue(rendered.contains("https://[redacted]@mcp.example.com/rpc?[redacted]#[redacted]"));
        assertFalse(rendered.contains("sk-secret-token"));
        assertFalse(rendered.contains("Bearer"));
        assertFalse(rendered.contains("acme"));
        assertFalse(rendered.contains("uri-pass"));
        assertFalse(rendered.contains("secret-query"));
        assertFalse(rendered.contains("frag"));
    }
}
