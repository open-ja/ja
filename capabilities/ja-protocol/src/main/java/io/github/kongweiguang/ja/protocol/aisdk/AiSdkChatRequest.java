/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.aisdk;

import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable parsed representation of a Vercel AI SDK v5+ {@code useChat} POST request body.
 *
 * @author kongweiguang
 * @param id optional client chat identifier
 * @param messages immutable ordered list of UI messages sent by {@code useChat}
 * @param trigger optional submission trigger (for example {@code submit-message})
 * @param metadata immutable extra top-level metadata object, if supplied
 */
public record AiSdkChatRequest(
        String id,
        List<UiMessage> messages,
        String trigger,
        Map<String, Object> metadata) {

    /** Normalizes optional identifiers and freezes message collections defensively. */
    public AiSdkChatRequest {
        id = normalizeOptional(id);
        messages = List.copyOf(messages == null ? List.of() : messages);
        trigger = normalizeOptional(trigger);
        metadata = metadata == null ? JsonMaps.empty() : JsonMaps.copyObject(metadata);
    }

    /**
     * One UI message entry inside {@code AiSdkChatRequest.messages}.
     *
     * @author kongweiguang
     * @param id optional UI message identifier
     * @param role required message role ({@code user}, {@code assistant}, or {@code system})
     * @param parts immutable ordered list of AI SDK v5+ message parts
     * @param content optional legacy flat text content fallback when {@code parts} is absent
     */
    public record UiMessage(
            String id,
            String role,
            List<UiPart> parts,
            String content) {

        /** Validates required role and freezes the part list defensively. */
        public UiMessage {
            id = normalizeOptional(id);
            Objects.requireNonNull(role, "role");
            if (role.isBlank()) {
                throw JaException.invalidArgument("role cannot be blank");
            }
            parts = List.copyOf(parts == null ? List.of() : parts);
        }
    }

    /**
     * One structured part inside an AI SDK v5+ {@code UiMessage.parts} array.
     *
     * @author kongweiguang
     * @param type required part discriminator (for example {@code text} or {@code file})
     * @param text optional text payload for {@code text} parts
     * @param url optional data URL or remote URL for {@code file} parts
     * @param mediaType optional MIME type declared by the client
     * @param filename optional client file name
     * @param raw immutable original part JSON object preserving extension attributes
     */
    public record UiPart(
            String type,
            String text,
            String url,
            String mediaType,
            String filename,
            Map<String, Object> raw) {

        /** Validates non-blank part type and normalizes optional fields. */
        public UiPart {
            Objects.requireNonNull(type, "type");
            if (type.isBlank()) {
                throw JaException.invalidArgument("type cannot be blank");
            }
            url = normalizeOptional(url);
            mediaType = normalizeOptional(mediaType);
            filename = normalizeOptional(filename);
            raw = raw == null ? JsonMaps.empty() : JsonMaps.copyObject(raw);
        }
    }

    /** Normalizes blank optional text fields to {@code null}. */
    private static String normalizeOptional(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        return value;
    }
}
