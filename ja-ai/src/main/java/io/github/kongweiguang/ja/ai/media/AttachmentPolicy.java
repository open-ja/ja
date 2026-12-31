/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.ai.media;

import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.AttachmentContent;
import io.github.kongweiguang.ja.ai.model.AttachmentLimits;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.ModelCapabilities;
import io.github.kongweiguang.ja.ai.model.SystemMessage;
import io.github.kongweiguang.ja.ai.model.ToolResultMessage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.HexFormat;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Attachment policy enforcing strict base64 decoding, pluggable {@link AttachmentValidator}
 * checks, capability negotiation, and cumulative byte and count budgets before any model request is
 * built.
 *
 * <p>All validation happens on decoded bytes with pre-decode base64 length checks so malformed or
 * oversized payloads cannot allocate unbounded memory. Attachment bodies are never included in
 * exception messages. By default, validation uses {@link BasicAttachmentValidator#INSTANCE};
 * callers may supply custom validators (such as antivirus or deep media scanners) through
 * {@link #withValidator(AttachmentValidator)} or
 * {@link #AttachmentPolicy(AttachmentLimits, AttachmentValidator)}.
 *
 * @author kongweiguang
 */
public final class AttachmentPolicy {
    private static final int MAX_VALIDATED_CACHE = 256;
    private static final ConcurrentHashMap<ValidatedCacheKey, Integer> VALIDATED_CACHE =
            new ConcurrentHashMap<>();

    private final AttachmentLimits limits;
    private final AttachmentValidator validator;

    /**
     * Creates a policy enforcing the supplied limits with {@link BasicAttachmentValidator#INSTANCE}.
     *
     * @param limits non-null attachment limits
     */
    public AttachmentPolicy(AttachmentLimits limits) {
        this(limits, BasicAttachmentValidator.INSTANCE);
    }

    /**
     * Creates a policy enforcing the supplied limits and custom attachment validator.
     *
     * @param limits non-null attachment limits
     * @param validator non-null attachment validator
     */
    public AttachmentPolicy(AttachmentLimits limits, AttachmentValidator validator) {
        this.limits = Objects.requireNonNull(limits, "limits");
        this.validator = Objects.requireNonNull(validator, "validator");
    }

    /** Creates a policy using framework default limits and {@link BasicAttachmentValidator#INSTANCE}. */
    public static AttachmentPolicy withDefaults() {
        return new AttachmentPolicy(AttachmentLimits.defaults());
    }

    /**
     * Creates a policy using framework default limits and the supplied custom validator.
     *
     * @param validator non-null attachment validator
     * @return policy delegating validation to {@code validator}
     */
    public static AttachmentPolicy withValidator(AttachmentValidator validator) {
        return new AttachmentPolicy(AttachmentLimits.defaults(), validator);
    }

    /**
     * Validates one already-constructed attachment against this policy's limits and validator.
     *
     * @param attachment attachment to validate
     */
    public void validate(AttachmentContent attachment) {
        if (attachment == null) {
            throw JaException.invalidAttachment("attachment must not be null");
        }
        if (attachment instanceof ImageContent image && image.isUrl()) {
            validateUrlImage(image, limits);
            return;
        }
        String mimeType = BasicAttachmentValidator.normalizeMimeType(attachment.mimeType());
        validateAttachment(attachment, limits, mimeType, false);
    }

    /**
     * Validates a remote URL image without base64 decoding or running byte-level validators.
     *
     * <p>When MIME is omitted, at least one image MIME type must remain permitted by
     * {@code effectiveLimits} so image-disabled policies still reject untyped URL images.
     */
    private static void validateUrlImage(ImageContent image, AttachmentLimits effectiveLimits) {
        ImageUrlValidator.validate(image.url());
        if (image.mimeType() != null) {
            String mimeType = BasicAttachmentValidator.normalizeMimeType(image.mimeType());
            if (!BasicAttachmentValidator.isImageMimeType(mimeType)) {
                throw JaException.invalidAttachment("Unsupported image MIME type: " + mimeType);
            }
            if (!effectiveLimits.allowedMimeTypes().contains(mimeType)) {
                throw JaException.unsupportedMedia(
                        "Attachment MIME type "
                                + mimeType
                                + " for modality "
                                + MediaModality.IMAGE
                                + " is not allowed by attachment policy");
            }
        } else if (effectiveLimits.allowedMimeTypes().stream()
                .noneMatch(BasicAttachmentValidator::isImageMimeType)) {
            throw JaException.unsupportedMedia(
                    "No image MIME types are allowed by attachment policy for URL image");
        }
    }

    /**
     * Validates every attachment across all messages and returns cumulative request usage.
     *
     * <p>Effective limits are the intersection of this policy and the model's attachment limits.
     * Capability modality and MIME checks run before count and byte budget checks so unsupported
     * media always surfaces as {@code UNSUPPORTED_MEDIA} rather than a budget error.
     *
     * @param messages conversation history containing possible attachments
     * @param capabilities target model capabilities
     * @return cumulative attachment count, decoded bytes, and encoded bytes
     */
    public AttachmentUsage validate(List<Message> messages, ModelCapabilities capabilities) {
        return validateInternal(messages, capabilities, null);
    }

    /**
     * Validates every attachment and returns the already-decoded bytes and digests for reuse.
     *
     * <p>The returned map is an {@link IdentityHashMap} keyed by the exact {@code AttachmentContent}
     * instance found in the messages. Returning the bytes produced during this single validation
     * pass lets session persistence compute stored attachment metadata without decoding base64 a
     * second time or keeping a long-lived byte cache.
     *
     * @param messages conversation history containing possible attachments
     * @param capabilities target model capabilities
     * @return validated attachment contents keyed by attachment instance
     */
    public Map<AttachmentContent, ValidatedAttachment> validateAndDecode(
            List<Message> messages, ModelCapabilities capabilities) {
        IdentityHashMap<AttachmentContent, ValidatedAttachment> validated = new IdentityHashMap<>();
        validateInternal(messages, capabilities, validated);
        return validated;
    }

    /**
     * Shared validation walk that enforces the same budgets and optionally collects decoded bytes.
     *
     * <p>Deduplicating this loop keeps {@link #validate} and {@link #validateAndDecode} aligned on
     * capability precedence, count budgets, and cumulative decoded-size overflow handling.
     */
    private AttachmentUsage validateInternal(
            List<Message> messages,
            ModelCapabilities capabilities,
            IdentityHashMap<AttachmentContent, ValidatedAttachment> validatedCollector) {
        if (messages == null) {
            throw JaException.invalidArgument("messages must not be null");
        }
        if (capabilities == null) {
            throw JaException.invalidArgument("capabilities must not be null");
        }
        AttachmentLimits effectiveLimits = limits.intersect(capabilities.attachmentLimits());
        int totalCount = 0;
        long totalDecodedBytes = 0;
        long totalEncodedBytes = 0;
        for (Message message : messages) {
            if (message == null) {
                throw JaException.invalidArgument("messages must not contain null entries");
            }
            int messageCount = 0;
            for (ContentBlock block : contentBlocks(message)) {
                if (!(block instanceof AttachmentContent attachment)) {
                    continue;
                }
                if (attachment instanceof ImageContent image && image.isUrl()) {
                    if (!capabilities.supportsModality(MediaModality.IMAGE)) {
                        throw JaException.unsupportedMedia(
                                "Model capabilities do not support attachment modality "
                                        + MediaModality.IMAGE
                                        + "; model input modalities="
                                        + capabilities.inputModalities()
                                        + ", allowed MIME types="
                                        + capabilities.allowedMimeTypes());
                    }
                    if (image.mimeType() != null) {
                        String mimeType =
                                BasicAttachmentValidator.normalizeMimeType(image.mimeType());
                        if (!capabilities.supportsMimeType(mimeType)
                                || !effectiveLimits.allowedMimeTypes().contains(mimeType)) {
                            throw JaException.unsupportedMedia(
                                    "Model capabilities or policy do not support attachment MIME type "
                                            + mimeType
                                            + " for modality "
                                            + MediaModality.IMAGE
                                            + "; model input modalities="
                                            + capabilities.inputModalities()
                                            + ", allowed MIME types="
                                            + capabilities.allowedMimeTypes());
                        }
                    } else if (effectiveLimits.allowedMimeTypes().stream()
                            .noneMatch(mime -> BasicAttachmentValidator.isImageMimeType(mime)
                                    && capabilities.supportsMimeType(mime))) {
                        throw JaException.unsupportedMedia(
                                "No image MIME types are allowed by model capabilities or"
                                        + " attachment policy for URL image");
                    }
                    messageCount = incrementCount(messageCount);
                    if (messageCount > effectiveLimits.maxAttachmentsPerMessage()) {
                        throw JaException.attachmentTooLarge(
                                "Message exceeds the maximum attachment count of "
                                        + effectiveLimits.maxAttachmentsPerMessage());
                    }
                    totalCount = incrementCount(totalCount);
                    if (totalCount > effectiveLimits.maxAttachmentsPerRequest()) {
                        throw JaException.attachmentTooLarge(
                                "Request exceeds the maximum attachment count of "
                                        + effectiveLimits.maxAttachmentsPerRequest());
                    }
                    ImageUrlValidator.validate(image.url());
                    continue;
                }
                String mimeType = BasicAttachmentValidator.normalizeMimeType(attachment.mimeType());
                if (!capabilities.supportsModality(attachment.modality())) {
                    throw JaException.unsupportedMedia(
                            "Model capabilities do not support attachment modality "
                                    + attachment.modality()
                                    + " for MIME type "
                                    + mimeType
                                    + "; model input modalities="
                                    + capabilities.inputModalities()
                                    + ", allowed MIME types="
                                    + capabilities.allowedMimeTypes());
                }
                if (!capabilities.supportsMimeType(mimeType)) {
                    throw JaException.unsupportedMedia(
                            "Model capabilities do not support attachment MIME type "
                                    + mimeType
                                    + " for modality "
                                    + attachment.modality()
                                    + "; model input modalities="
                                    + capabilities.inputModalities()
                                    + ", allowed MIME types="
                                    + capabilities.allowedMimeTypes());
                }
                messageCount = incrementCount(messageCount);
                if (messageCount > effectiveLimits.maxAttachmentsPerMessage()) {
                    throw JaException.attachmentTooLarge(
                            "Message exceeds the maximum attachment count of "
                                    + effectiveLimits.maxAttachmentsPerMessage());
                }
                totalCount = incrementCount(totalCount);
                if (totalCount > effectiveLimits.maxAttachmentsPerRequest()) {
                    throw JaException.attachmentTooLarge(
                            "Request exceeds the maximum attachment count of "
                                    + effectiveLimits.maxAttachmentsPerRequest());
                }
                boolean collectDecoded = validatedCollector != null;
                DecodedAttachment decoded =
                        validateAttachment(attachment, effectiveLimits, mimeType, collectDecoded);
                totalDecodedBytes = checkedAdd(totalDecodedBytes, decoded.decodedLength());
                totalEncodedBytes = checkedAdd(totalEncodedBytes, attachment.base64Data().length());
                if (totalDecodedBytes > effectiveLimits.maxRequestBytes()) {
                    throw JaException.attachmentTooLarge(
                            "Request attachment decoded bytes exceed the maximum allowed size of "
                                    + effectiveLimits.maxRequestBytes()
                                    + " bytes");
                }
                if (collectDecoded) {
                    validatedCollector.put(
                            attachment,
                            new ValidatedAttachment(
                                    attachment, decoded.decodedBytes(), decoded.sha256Hex()));
                }
            }
        }
        return new AttachmentUsage(totalCount, totalDecodedBytes, totalEncodedBytes);
    }

    /** Validates one attachment against the supplied effective limits and returns decoded data. */
    private DecodedAttachment validateAttachment(
            AttachmentContent attachment,
            AttachmentLimits effectiveLimits,
            String mimeType,
            boolean computeDigest) {
        MediaModality expectedModality = BasicAttachmentValidator.modalityOf(mimeType);
        if (expectedModality == null) {
            throw JaException.unsupportedMedia(
                    "Unsupported attachment MIME type "
                            + mimeType
                            + " for modality "
                            + attachment.modality());
        }
        if (!effectiveLimits.allowedMimeTypes().contains(mimeType)) {
            throw JaException.unsupportedMedia(
                    "Attachment MIME type "
                            + mimeType
                            + " for modality "
                            + attachment.modality()
                            + " is not allowed by attachment policy");
        }
        if (attachment.modality() != expectedModality) {
            throw JaException.invalidAttachment(
                    "Attachment modality does not match its MIME type: " + mimeType);
        }
        String fileName = null;
        if (attachment instanceof DocumentContent document) {
            fileName = document.fileName();
            BasicAttachmentValidator.validateFileName(fileName);
        }
        String base64Data = attachment.base64Data();
        // Share the bounded metadata cache only for the stateless default validator so custom
        // validators are always invoked and never retained inside a static map.
        boolean useCache = validator == BasicAttachmentValidator.INSTANCE;
        ValidatedCacheKey cacheKey = useCache && base64Data != null
                ? new ValidatedCacheKey(mimeType, fileName, base64Data)
                : null;
        if (!computeDigest && cacheKey != null) {
            Integer cachedLength = VALIDATED_CACHE.get(cacheKey);
            if (cachedLength != null) {
                if (cachedLength > effectiveLimits.maxFileBytes()) {
                    throw JaException.attachmentTooLarge(
                            "Attachment exceeds the maximum allowed size of "
                                    + effectiveLimits.maxFileBytes()
                                    + " bytes");
                }
                return new DecodedAttachment(null, cachedLength, null);
            }
        }
        byte[] decodedBytes = decodeStrictBase64(base64Data, effectiveLimits.maxFileBytes());
        if (decodedBytes.length > effectiveLimits.maxFileBytes()) {
            throw JaException.attachmentTooLarge(
                    "Attachment exceeds the maximum allowed size of "
                            + effectiveLimits.maxFileBytes()
                            + " bytes");
        }
        validator.validate(new AttachmentCandidate(
                mimeType, attachment.modality(), fileName, decodedBytes, effectiveLimits));
        if (cacheKey != null) {
            cacheValidatedLength(cacheKey, decodedBytes.length);
        }
        String digest = computeDigest ? sha256Hex(decodedBytes) : null;
        return new DecodedAttachment(decodedBytes, decodedBytes.length, digest);
    }

    /** Caches only the validated decoded length under a bounded map, never retaining raw bytes. */
    private static void cacheValidatedLength(ValidatedCacheKey key, int decodedLength) {
        if (!VALIDATED_CACHE.containsKey(key) && VALIDATED_CACHE.size() >= MAX_VALIDATED_CACHE) {
            VALIDATED_CACHE.clear();
        }
        VALIDATED_CACHE.putIfAbsent(key, decodedLength);
    }

    /** Computes the lowercase SHA-256 hex digest of already-validated decoded bytes. */
    private static String sha256Hex(byte[] decodedBytes) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(decodedBytes));
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is unavailable in this runtime", error);
        }
    }

    /**
     * Decodes strict padded base64 after checking the encoded and expected decoded sizes.
     *
     * <p>Length checks and syntax validation happen before allocating the decoded array. Non-zero
     * padding bits and whitespace are rejected so only canonical standard base64 is accepted.
     */
    private static byte[] decodeStrictBase64(String base64Data, long maxFileBytes) {
        if (base64Data == null || base64Data.isBlank()) {
            throw JaException.invalidAttachment("Attachment base64Data must not be blank");
        }
        int length = base64Data.length();
        if (length > maxEncodedLength(maxFileBytes)) {
            throw JaException.attachmentTooLarge(
                    "Attachment base64 payload exceeds the maximum allowed size of "
                            + maxFileBytes
                            + " decoded bytes");
        }
        if ((length & 3) != 0) {
            throw JaException.invalidAttachment(
                    "Attachment base64Data is not valid strict base64");
        }
        int padding = 0;
        boolean sawPadding = false;
        for (int index = 0; index < length; index++) {
            char character = base64Data.charAt(index);
            if (character == '=') {
                if (index < length - 2) {
                    throw JaException.invalidAttachment(
                            "Attachment base64Data is not valid strict base64");
                }
                sawPadding = true;
                padding++;
                continue;
            }
            if (sawPadding || !isBase64Character(character)) {
                throw JaException.invalidAttachment(
                        "Attachment base64Data is not valid strict base64");
            }
        }
        if (padding == 2) {
            int value = base64Value(base64Data.charAt(length - 3));
            if ((value & 0x0F) != 0) {
                throw JaException.invalidAttachment(
                        "Attachment base64Data is not valid strict base64");
            }
        } else if (padding == 1) {
            int value = base64Value(base64Data.charAt(length - 2));
            if ((value & 0x03) != 0) {
                throw JaException.invalidAttachment(
                        "Attachment base64Data is not valid strict base64");
            }
        }
        long expectedDecodedLength = ((long) length / 4) * 3 - padding;
        if (expectedDecodedLength <= 0) {
            throw JaException.invalidAttachment(
                    "Attachment base64Data is not valid strict base64");
        }
        if (expectedDecodedLength > maxFileBytes) {
            throw JaException.attachmentTooLarge(
                    "Attachment decoded size exceeds the maximum allowed size of "
                            + maxFileBytes
                            + " bytes");
        }
        byte[] decoded;
        try {
            decoded = Base64.getDecoder().decode(base64Data);
        } catch (IllegalArgumentException error) {
            throw JaException.invalidAttachment(
                    "Attachment base64Data is not valid strict base64");
        }
        if (decoded.length == 0) {
            throw JaException.invalidAttachment("Attachment must not be empty");
        }
        if (decoded.length > maxFileBytes) {
            throw JaException.attachmentTooLarge(
                    "Attachment exceeds the maximum allowed size of " + maxFileBytes + " bytes");
        }
        return decoded;
    }

    /** Computes the maximum base64 character length for a decoded byte budget without overflow. */
    private static long maxEncodedLength(long maxFileBytes) {
        long groups = maxFileBytes / 3 + (maxFileBytes % 3 == 0 ? 0 : 1);
        if (groups > Long.MAX_VALUE / 4) {
            return Long.MAX_VALUE;
        }
        return groups * 4;
    }

    /** Returns whether the character belongs to the standard base64 alphabet. */
    private static boolean isBase64Character(char character) {
        return (character >= 'A' && character <= 'Z')
                || (character >= 'a' && character <= 'z')
                || (character >= '0' && character <= '9')
                || character == '+'
                || character == '/';
    }

    /** Returns the six-bit value of a validated standard base64 character. */
    private static int base64Value(char character) {
        if (character >= 'A' && character <= 'Z') {
            return character - 'A';
        }
        if (character >= 'a' && character <= 'z') {
            return character - 'a' + 26;
        }
        if (character >= '0' && character <= '9') {
            return character - '0' + 52;
        }
        if (character == '+') {
            return 62;
        }
        if (character == '/') {
            return 63;
        }
        throw JaException.invalidAttachment("Attachment base64Data is not valid strict base64");
    }

    /** Extracts content blocks from each sealed message variant; system messages carry no blocks. */
    private static List<ContentBlock> contentBlocks(Message message) {
        return switch (message) {
            case SystemMessage ignored -> List.of();
            case UserMessage user -> user.content();
            case AssistantMessage assistant -> assistant.content();
            case ToolResultMessage tool -> tool.content();
        };
    }

    /** Increments a count defensively so impossible overflow becomes a budget error. */
    private static int incrementCount(int current) {
        if (current == Integer.MAX_VALUE) {
            throw JaException.attachmentTooLarge("Attachment count budget overflow");
        }
        return current + 1;
    }

    /** Adds byte totals with overflow detection so cumulative budgets can never wrap negative. */
    static long checkedAdd(long left, long right) {
        try {
            return Math.addExact(left, right);
        } catch (ArithmeticException error) {
            throw JaException.attachmentTooLarge("Attachment byte budget overflow");
        }
    }

    /** Key for validated attachment metadata; never retains decoded byte arrays. */
    private record ValidatedCacheKey(String mimeType, String fileName, String base64Data) {
    }

    /** Decoded bytes (null on metadata-only cache hits), length, and optional digest. */
    private record DecodedAttachment(byte[] decodedBytes, int decodedLength, String sha256Hex) {
    }
}
