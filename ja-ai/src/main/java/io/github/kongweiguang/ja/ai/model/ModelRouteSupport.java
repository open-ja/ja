/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.ai.model;

import io.github.kongweiguang.ja.ai.error.JaException;
import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Pure Java routing helpers for official vendor origin verification, protocol defaults, and
 * deterministic endpoint expansion across the built-in wire protocols.
 *
 * <p>Centralizing origin checks ensures default vendor credential identifiers are never assigned
 * to custom or official-compatible proxy origins. Centralizing endpoint resolution parses each
 * endpoint URI once, inspects only raw URI components, and expands bare bases, versioned bases,
 * templates, and complete endpoints exactly once while failing fast on conflicting protocol
 * suffixes, embedded userinfo, invalid ports, or invalid Gemini model URLs.
 *
 * @author kongweiguang
 */
public final class ModelRouteSupport {
    /** Default credential identifier for official OpenAI endpoints. */
    public static final String OPENAI_CREDENTIAL_ID = "OPENAI_API_KEY";
    /** Default credential identifier for official Anthropic endpoints. */
    public static final String ANTHROPIC_CREDENTIAL_ID = "ANTHROPIC_API_KEY";
    /** Default credential identifier for official Google Gemini endpoints. */
    public static final String GEMINI_CREDENTIAL_ID = "GEMINI_API_KEY";
    /** Canonical OpenAI API base URI. */
    public static final URI DEFAULT_OPENAI_BASE_URL = URI.create("https://api.openai.com/v1");
    /** Canonical Anthropic API base URI. */
    public static final URI DEFAULT_ANTHROPIC_BASE_URL = URI.create("https://api.anthropic.com/v1");
    /** Canonical Google Gemini API base URI. */
    public static final URI DEFAULT_GEMINI_BASE_URL =
            URI.create("https://generativelanguage.googleapis.com/v1beta");

    private static final String OPENAI_ORIGIN = "https://api.openai.com:443";
    private static final String ANTHROPIC_ORIGIN = "https://api.anthropic.com:443";
    private static final String GEMINI_ORIGIN = "https://generativelanguage.googleapis.com:443";

    private static final String OPENAI_COMPLETIONS_SUFFIX = "/chat/completions";
    private static final String OPENAI_RESPONSES_SUFFIX = "/responses";
    private static final String ANTHROPIC_MESSAGES_SUFFIX = "/messages";
    private static final List<String> TERMINAL_SUFFIXES = List.of(
            OPENAI_COMPLETIONS_SUFFIX, OPENAI_RESPONSES_SUFFIX, ANTHROPIC_MESSAGES_SUFFIX);

    private static final Map<String, ProtocolSpec> HTTP_PROTOCOLS = Map.of(
            ModelApi.OPENAI_COMPLETIONS, new ProtocolSpec(
                    "openai", OPENAI_ORIGIN, OPENAI_CREDENTIAL_ID,
                    DEFAULT_OPENAI_BASE_URL, OPENAI_COMPLETIONS_SUFFIX,
                    ModelCapabilities::openAiOfficialDefaults),
            ModelApi.OPENAI_RESPONSES, new ProtocolSpec(
                    "openai", OPENAI_ORIGIN, OPENAI_CREDENTIAL_ID,
                    DEFAULT_OPENAI_BASE_URL, OPENAI_RESPONSES_SUFFIX,
                    ModelCapabilities::openAiOfficialDefaults),
            ModelApi.ANTHROPIC_MESSAGES, new ProtocolSpec(
                    "anthropic", ANTHROPIC_ORIGIN, ANTHROPIC_CREDENTIAL_ID,
                    DEFAULT_ANTHROPIC_BASE_URL, ANTHROPIC_MESSAGES_SUFFIX,
                    ModelCapabilities::anthropicOfficialDefaults),
            ModelApi.GOOGLE_GEMINI, new ProtocolSpec(
                    "google", GEMINI_ORIGIN, GEMINI_CREDENTIAL_ID,
                    DEFAULT_GEMINI_BASE_URL, null,
                    ModelCapabilities::geminiOfficialDefaults));

    private static final String STREAM_GENERATE_ACTION = ":streamGenerateContent";
    private static final String MODEL_PLACEHOLDER = "{model}";
    private static final String MODEL_ID_PLACEHOLDER = "{modelId}";
    private static final String MOCK_ENDPOINT = "http://localhost/mock";
    private static final String REDACTED_ENDPOINT = "<invalid-endpoint>";
    private static final String INVALID_PORT_MESSAGE = "Model endpoint port must be between 1 and 65535";
    private static final Pattern GEMINI_MODEL_ACTION =
            Pattern.compile("/models/([^/?#:]+):streamGenerateContent$");
    private static final Pattern GEMINI_PLACEHOLDER_PATH =
            Pattern.compile("/models/(?:\\{model}|\\{modelId\\}):streamGenerateContent$");
    private static final Pattern VERSION_SEGMENT =
            Pattern.compile("v\\d+(?:(?:alpha|beta)\\d*)?", Pattern.CASE_INSENSITIVE);
    private static final Pattern ENCODED_PATH_BREAKER =
            Pattern.compile("%2f|%5c", Pattern.CASE_INSENSITIVE);

    /** Prevents instantiation of this static utility class. */
    private ModelRouteSupport() {
    }

    /**
     * Returns the default provider identifier for a protocol, using {@code custom} for unknown or
     * extension-defined protocols.
     */
    public static String defaultProvider(String api) {
        Objects.requireNonNull(api, "api");
        if (ModelApi.MOCK.equals(api)) {
            return "mock";
        }
        ProtocolSpec spec = HTTP_PROTOCOLS.get(api);
        return spec == null ? "custom" : spec.provider();
    }

    /**
     * Selects the compatibility profile appropriate to a protocol and endpoint. Official vendor
     * HTTPS origins use {@link CompatibilityProfile#standard()}; custom origins stay conservative.
     */
    public static CompatibilityProfile defaultCompatibility(String api, URI endpoint) {
        Objects.requireNonNull(api, "api");
        return ModelApi.MOCK.equals(api) || isOfficialOrigin(api, endpoint)
                ? CompatibilityProfile.standard()
                : CompatibilityProfile.conservative();
    }

    /**
     * Returns whether {@code endpoint} matches the canonical official HTTPS origin (with no
     * embedded userinfo) for {@code api}.
     */
    public static boolean isOfficialOrigin(String api, URI endpoint) {
        return defaultCredentialId(api, endpoint) != null;
    }

    /**
     * Returns the official vendor credential identifier only when both protocol and normalized
     * origin ({@code scheme://host:effectivePort}) match the canonical vendor origin over HTTPS
     * without embedded userinfo; otherwise returns {@code null}.
     */
    public static String defaultCredentialId(String api, URI endpoint) {
        if (api == null || endpoint == null || endpoint.getRawUserInfo() != null) {
            return null;
        }
        ProtocolSpec spec = HTTP_PROTOCOLS.get(api);
        if (spec == null) {
            return null;
        }
        return spec.officialOrigin().equals(normalizedOrigin(endpoint)) ? spec.credentialId() : null;
    }

    /**
     * Selects protocol defaults with origin-aware presets for all built-in protocols: official
     * origins receive protocol-specific capabilities while custom origins stay conservative.
     */
    public static ModelCapabilities defaultCapabilities(String api, URI endpoint) {
        Objects.requireNonNull(api, "api");
        if (ModelApi.MOCK.equals(api)) {
            return ModelCapabilities.openAiOfficialDefaults();
        }
        ProtocolSpec spec = HTTP_PROTOCOLS.get(api);
        return spec != null && isOfficialOrigin(api, endpoint)
                ? spec.officialCapabilities().get()
                : ModelCapabilities.conservative();
    }

    /**
     * Resolves a complete endpoint for one built-in protocol from an optional base URL, versioned
     * base, template, or complete endpoint. Expansion is deterministic and idempotent, strips
     * fragments, preserves raw query parameters for HTTP protocols, and normalizes Gemini's single
     * {@code alt=sse} parameter.
     */
    public static URI resolveEndpoint(String api, String model, String baseOrEndpoint) {
        if (ModelApi.MOCK.equals(api)) {
            return baseOrEndpoint == null || baseOrEndpoint.isBlank()
                    ? URI.create(MOCK_ENDPOINT)
                    : parseHttpUri(baseOrEndpoint.strip());
        }
        ProtocolSpec spec = api == null || api.isBlank() ? null : HTTP_PROTOCOLS.get(api);
        if (spec == null) {
            throw JaException.invalidArgument("Unsupported model api: " + api);
        }
        return ModelApi.GOOGLE_GEMINI.equals(api)
                ? resolveGeminiEndpointInternal(model, baseOrEndpoint)
                : resolveStandardEndpoint(api, spec, baseOrEndpoint);
    }

    /** Computes {@code scheme://host:effectivePort} in lower case, or {@code null} when incomplete. */
    public static String normalizedOrigin(URI uri) {
        if (uri == null || uri.getScheme() == null || uri.getHost() == null) {
            return null;
        }
        String scheme = uri.getScheme().toLowerCase(Locale.ROOT);
        int port = uri.getPort();
        if (port == -1) {
            port = "https".equals(scheme) ? 443 : "http".equals(scheme) ? 80 : -1;
        }
        return scheme + "://" + uri.getHost().toLowerCase(Locale.ROOT) + ":" + port;
    }

    /** Compares two endpoints by normalized origin, treating missing origins as distinct. */
    public static boolean sameOrigin(URI left, URI right) {
        String leftOrigin = normalizedOrigin(left);
        return leftOrigin != null && leftOrigin.equals(normalizedOrigin(right));
    }

    /**
     * Compares two endpoints by normalized origin and raw userinfo so embedded credentials are
     * never treated as the same trust origin as an unauthenticated authority.
     */
    public static boolean sameTrustOrigin(URI left, URI right) {
        return left != null && right != null && sameOrigin(left, right)
                && Objects.equals(left.getRawUserInfo(), right.getRawUserInfo());
    }

    /**
     * Redacts embedded userinfo and non-harmless query content from a URI for logs and errors,
     * keeping only the harmless {@code alt=sse} query intact.
     */
    public static String redactEndpoint(URI uri) {
        if (uri == null) {
            return REDACTED_ENDPOINT;
        }
        try {
            StringBuilder result = new StringBuilder();
            String scheme = uri.getScheme();
            String authority = uri.getRawAuthority();
            if (scheme != null && authority != null) {
                int userInfoSeparator = authority.lastIndexOf('@');
                result.append(scheme).append("://")
                        .append(userInfoSeparator >= 0 ? authority.substring(userInfoSeparator + 1) : authority);
            }
            String rawPath = uri.getRawPath();
            if (rawPath != null) {
                result.append(rawPath);
            }
            String rawQuery = uri.getRawQuery();
            if (rawQuery != null && !rawQuery.isEmpty()) {
                result.append('?').append(isHarmlessAltSseQuery(rawQuery) ? rawQuery : "<redacted>");
            }
            return result.toString();
        } catch (RuntimeException error) {
            return REDACTED_ENDPOINT;
        }
    }

    /** Parses and redacts a raw endpoint string for safe diagnostics. */
    public static String redactEndpoint(String raw) {
        if (raw == null || raw.isBlank()) {
            return REDACTED_ENDPOINT;
        }
        try {
            return redactEndpoint(URI.create(raw.strip()));
        } catch (IllegalArgumentException error) {
            return REDACTED_ENDPOINT;
        }
    }

    /**
     * Normalizes a Gemini model identifier by trimming whitespace and stripping a single leading
     * {@code models/} prefix, rejecting blank, path-breaking, or encoded-separator values.
     */
    public static String normalizeGeminiModelName(String modelName) {
        Objects.requireNonNull(modelName, "modelName");
        String trimmed = modelName.strip();
        String normalized = trimmed.startsWith("models/")
                ? trimmed.substring("models/".length()) : trimmed;
        if (normalized.isEmpty()) {
            throw JaException.invalidArgument("Gemini model name must not be blank");
        }
        if (ENCODED_PATH_BREAKER.matcher(normalized).find()) {
            throw JaException.invalidArgument(
                    "Invalid encoded character in Gemini model name: " + normalized);
        }
        for (int index = 0; index < normalized.length(); index++) {
            char ch = normalized.charAt(index);
            if (ch == '/' || ch == '\\' || ch == ':' || ch == '?' || ch == '#'
                    || Character.isWhitespace(ch)) {
                throw JaException.invalidArgument(
                        "Invalid character in Gemini model name: " + normalized);
            }
        }
        return normalized;
    }

    /** Resolves a canonical Gemini streaming endpoint via {@link #resolveEndpoint}. */
    public static URI resolveGeminiEndpoint(String modelName, String baseOrEndpoint) {
        return resolveEndpoint(ModelApi.GOOGLE_GEMINI, modelName, baseOrEndpoint);
    }

    /**
     * Validates that {@code endpoint} is non-null without embedded userinfo and, for built-in HTTP
     * protocols (or when {@code api} is {@code null}), enforces an absolute {@code http}/{@code
     * https} scheme, non-blank host, and explicit TCP port in {@code 1..65535}.
     */
    public static URI validateEndpoint(String api, URI endpoint) {
        Objects.requireNonNull(endpoint, "endpoint");
        if (endpoint.getRawUserInfo() != null) {
            throw JaException.invalidArgument("Model endpoint must not contain embedded userinfo");
        }
        if (api == null || HTTP_PROTOCOLS.containsKey(api)) {
            String scheme = endpoint.getScheme();
            String host = endpoint.getHost();
            if (scheme == null || host == null || host.isBlank()
                    || !("http".equalsIgnoreCase(scheme) || "https".equalsIgnoreCase(scheme))) {
                throw JaException.invalidArgument(
                        "Model endpoint must be an absolute http(s) URI: " + redactEndpoint(endpoint));
            }
            validateExplicitPort(endpoint);
        }
        return endpoint;
    }

    /** Retargets an already resolved Gemini streaming endpoint to another model without re-expanding. */
    public static URI retargetGeminiEndpoint(URI primaryEndpoint, String targetModel) {
        Objects.requireNonNull(primaryEndpoint, "primaryEndpoint");
        String normalizedTarget = normalizeGeminiModelName(targetModel);
        validateEndpoint(ModelApi.GOOGLE_GEMINI, primaryEndpoint);
        String rawPath = primaryEndpoint.getRawPath() == null ? "" : primaryEndpoint.getRawPath();
        Matcher matcher = GEMINI_MODEL_ACTION.matcher(rawPath);
        if (!matcher.find()) {
            throw JaException.invalidArgument(
                    "Cannot retarget opaque Gemini endpoint to another model; configure an explicit baseUrl");
        }
        String existingModel = matcher.group(1);
        String rawQuery = primaryEndpoint.getRawQuery();
        String normalizedQuery = normalizeGeminiQuery(rawQuery);
        if (existingModel.equals(normalizedTarget) && Objects.equals(rawQuery, normalizedQuery)) {
            return primaryEndpoint;
        }
        String targetPath = existingModel.equals(normalizedTarget)
                ? rawPath
                : rawPath.substring(0, matcher.start(1)) + normalizedTarget + rawPath.substring(matcher.end(1));
        return buildEndpointUri(primaryEndpoint, targetPath, normalizedQuery);
    }

    /** Ensures a resolved Gemini endpoint carries the normalized {@code alt=sse} query. */
    public static URI ensureGeminiStreamQuery(URI endpoint) {
        Objects.requireNonNull(endpoint, "endpoint");
        String rawQuery = endpoint.getRawQuery();
        String normalizedQuery = normalizeGeminiQuery(rawQuery);
        return Objects.equals(rawQuery, normalizedQuery)
                ? endpoint : buildEndpointUri(endpoint, endpoint.getRawPath(), normalizedQuery);
    }

    /**
     * Extracts the base URL from an expanded Gemini {@code /models/<model>:streamGenerateContent}
     * endpoint (dropping {@code alt=sse} and any fragment) for derived model references.
     */
    public static String extractGeminiBaseUrl(String endpoint) {
        if (endpoint == null || endpoint.isBlank()) {
            return null;
        }
        String withoutFragment = stripFragment(endpoint.strip());
        int queryIndex = withoutFragment.indexOf('?');
        String basePart = queryIndex < 0 ? withoutFragment : withoutFragment.substring(0, queryIndex);
        String query = queryIndex < 0 ? null : withoutFragment.substring(queryIndex + 1);
        String normalizedBasePart = trimTrailingSlashes(basePart, 0);
        Matcher matcher = GEMINI_MODEL_ACTION.matcher(normalizedBasePart);
        if (matcher.find()) {
            int schemeEnd = normalizedBasePart.indexOf("://");
            String prefix = trimTrailingSlashes(
                    normalizedBasePart.substring(0, matcher.start()), schemeEnd < 0 ? 0 : schemeEnd + 3);
            String remainingQuery = removeAltSse(query);
            return remainingQuery == null ? prefix : prefix + "?" + remainingQuery;
        }
        int schemeEnd = basePart.indexOf("://");
        String normalizedBase = trimTrailingSlashes(basePart, schemeEnd < 0 ? 0 : schemeEnd + 3);
        return query == null || query.isBlank() ? normalizedBase : normalizedBase + "?" + query;
    }

    /** Resolves a non-Gemini HTTP protocol endpoint with idempotent path and raw query handling. */
    private static URI resolveStandardEndpoint(String api, ProtocolSpec spec, String baseOrEndpoint) {
        String raw = baseOrEndpoint == null || baseOrEndpoint.isBlank()
                ? spec.defaultBaseUrl().toString() : baseOrEndpoint.strip();
        URI uri = parseHttpUri(raw);
        String path = trimTrailingSlashes(uri.getRawPath(), 0);
        String lowerPath = path.toLowerCase(Locale.ROOT);
        String suffix = spec.suffix();
        if (TERMINAL_SUFFIXES.stream().anyMatch(t -> !t.equals(suffix) && lowerPath.endsWith(t))
                || lowerPath.contains(":streamgeneratecontent")
                || lowerPath.contains(":generatecontent")) {
            throw JaException.invalidArgument(
                    "Endpoint path conflicts with protocol " + api + ": " + redactEndpoint(uri));
        }
        String resolvedPath;
        if (lowerPath.endsWith(suffix)) {
            resolvedPath = path.substring(0, path.length() - suffix.length()) + suffix;
        } else {
            resolvedPath = path + (endsWithVersionSegment(path) ? suffix : "/v1" + suffix);
        }
        return buildEndpointUri(uri, resolvedPath, uri.getRawQuery());
    }

    /** Resolves a Gemini endpoint through explicit model actions, templates, or base expansion. */
    private static URI resolveGeminiEndpointInternal(String modelName, String baseOrEndpoint) {
        String normalizedModel = normalizeGeminiModelName(modelName);
        String raw = baseOrEndpoint == null || baseOrEndpoint.isBlank()
                ? DEFAULT_GEMINI_BASE_URL.toString() : baseOrEndpoint.strip();
        boolean hasPlaceholder = raw.contains(MODEL_PLACEHOLDER) || raw.contains(MODEL_ID_PLACEHOLDER);
        if (hasPlaceholder) {
            validateGeminiPlaceholderPath(raw);
        }
        URI uri = parseHttpUri(stripFragment(raw)
                .replace(MODEL_PLACEHOLDER, normalizedModel)
                .replace(MODEL_ID_PLACEHOLDER, normalizedModel));
        String rawPath = trimTrailingSlashes(uri.getRawPath(), 0);
        String lowerPath = rawPath.toLowerCase(Locale.ROOT);
        if (ENCODED_PATH_BREAKER.matcher(rawPath).find()) {
            throw JaException.invalidArgument(
                    "Gemini endpoint path must not contain encoded path separators: " + redactEndpoint(uri));
        }
        for (String terminal : TERMINAL_SUFFIXES) {
            if (lowerPath.endsWith(terminal)) {
                throw JaException.invalidArgument(
                        "Gemini endpoint path conflicts with protocol suffix " + terminal + ": " + redactEndpoint(uri));
            }
        }
        int streamActionIndex = rawPath.indexOf(STREAM_GENERATE_ACTION);
        if (lowerPath.contains(":generatecontent")
                || (lowerPath.contains(":streamgeneratecontent") && !rawPath.endsWith(STREAM_GENERATE_ACTION))
                || (streamActionIndex >= 0 && streamActionIndex != rawPath.length() - STREAM_GENERATE_ACTION.length())) {
            throw JaException.invalidArgument(
                    "Gemini endpoint path has an invalid streaming action: " + redactEndpoint(uri));
        }
        String resolvedPath;
        Matcher matcher = GEMINI_MODEL_ACTION.matcher(rawPath);
        if (matcher.find()) {
            String segment = matcher.group(1);
            if (!hasPlaceholder && !segment.equals(normalizedModel)) {
                throw JaException.invalidArgument(
                        "Gemini endpoint model '" + segment + "' conflicts with requested model '" + normalizedModel + "'");
            }
            resolvedPath = rawPath;
        } else if (hasPlaceholder) {
            throw JaException.invalidArgument(
                    "Gemini model template must end with /models/{model}:streamGenerateContent");
        } else if (rawPath.endsWith(STREAM_GENERATE_ACTION)) {
            resolvedPath = rawPath;
        } else {
            String prefix = endsWithVersionSegment(rawPath) ? rawPath : rawPath + "/v1beta";
            resolvedPath = prefix + "/models/" + normalizedModel + STREAM_GENERATE_ACTION;
        }
        return buildEndpointUri(uri, resolvedPath, normalizeGeminiQuery(uri.getRawQuery()));
    }

    /** Validates that Gemini placeholders appear exactly once inside the terminal template path. */
    private static void validateGeminiPlaceholderPath(String raw) {
        String pathPart = extractRawPath(raw);
        int rawPlaceholders = countOccurrences(raw, MODEL_PLACEHOLDER)
                + countOccurrences(raw, MODEL_ID_PLACEHOLDER);
        int pathPlaceholders = countOccurrences(pathPart, MODEL_PLACEHOLDER)
                + countOccurrences(pathPart, MODEL_ID_PLACEHOLDER);
        if (rawPlaceholders != pathPlaceholders) {
            throw JaException.invalidArgument(
                    "Gemini model placeholders are only allowed in the endpoint path");
        }
        if (rawPlaceholders != 1) {
            throw JaException.invalidArgument(
                    "Gemini model template must contain exactly one {model} or {modelId} placeholder");
        }
        if (!GEMINI_PLACEHOLDER_PATH.matcher(trimTrailingSlashes(pathPart, 0)).find()) {
            throw JaException.invalidArgument(
                    "Gemini model template must end with /models/{model}:streamGenerateContent");
        }
    }

    private static String extractRawPath(String raw) {
        int schemeSep = raw.indexOf("://");
        if (schemeSep < 0) {
            return "";
        }
        int pathStart = indexOfAny(raw, schemeSep + 3, '/', '?', '#');
        if (pathStart >= raw.length() || raw.charAt(pathStart) != '/') {
            return "";
        }
        return raw.substring(pathStart, indexOfAny(raw, pathStart, '?', '#'));
    }

    private static int indexOfAny(String text, int start, char... targets) {
        for (int i = start; i < text.length(); i++) {
            char ch = text.charAt(i);
            for (char target : targets) {
                if (ch == target) {
                    return i;
                }
            }
        }
        return text.length();
    }

    private static int countOccurrences(String text, String needle) {
        int count = 0;
        for (int index = 0; (index = text.indexOf(needle, index)) >= 0; index += needle.length()) {
            count++;
        }
        return count;
    }

    private static String stripFragment(String value) {
        int fragmentIndex = value.indexOf('#');
        return fragmentIndex < 0 ? value : value.substring(0, fragmentIndex);
    }

    private static String trimTrailingSlashes(String value, int minLength) {
        if (value == null) {
            return "";
        }
        int end = value.length();
        while (end > minLength && value.charAt(end - 1) == '/') {
            end--;
        }
        return end == value.length() ? value : value.substring(0, end);
    }

    private static boolean endsWithVersionSegment(String path) {
        int lastSlash = path.lastIndexOf('/');
        return VERSION_SEGMENT.matcher(lastSlash < 0 ? path : path.substring(lastSlash + 1)).matches();
    }

    private static URI buildEndpointUri(URI original, String rawPath, String rawQuery) {
        StringBuilder value = new StringBuilder()
                .append(original.getScheme()).append("://").append(original.getRawAuthority());
        if (rawPath != null && !rawPath.isEmpty()) {
            if (rawPath.charAt(0) != '/') {
                value.append('/');
            }
            value.append(rawPath);
        }
        if (rawQuery != null && !rawQuery.isEmpty()) {
            value.append('?').append(rawQuery);
        }
        return parseUri(value.toString());
    }

    /**
     * Normalizes Gemini's query string: rejects conflicting {@code alt} values, collapses duplicate
     * {@code alt=sse} entries into one, preserves all other raw parameters in order, and appends
     * {@code alt=sse} when absent.
     */
    private static String normalizeGeminiQuery(String query) {
        List<String> params = new ArrayList<>();
        boolean altSeen = false;
        if (query != null && !query.isEmpty()) {
            for (String param : query.split("&", -1)) {
                if (param.isEmpty()) {
                    continue;
                }
                QueryParam decoded = decodeQueryParam(param);
                if (decoded.isAlt()) {
                    if (!decoded.isSseValue()) {
                        throw JaException.invalidArgument("Gemini endpoint alt parameter must be sse");
                    }
                    if (!altSeen) {
                        params.add("alt=sse");
                        altSeen = true;
                    }
                    continue;
                }
                params.add(param);
            }
        }
        if (!altSeen) {
            params.add("alt=sse");
        }
        return String.join("&", params);
    }

    /** Drops percent-encoded {@code alt=sse} pairs when converting an action URL back to a base. */
    private static String removeAltSse(String query) {
        if (query == null || query.isBlank()) {
            return null;
        }
        List<String> kept = new ArrayList<>();
        for (String param : query.split("&", -1)) {
            if (!param.isEmpty() && !decodeQueryParam(param).isAltSse()) {
                kept.add(param);
            }
        }
        return kept.isEmpty() ? null : String.join("&", kept);
    }

    /** Returns whether every non-empty query pair decodes to {@code alt=sse} at least once. */
    private static boolean isHarmlessAltSseQuery(String rawQuery) {
        boolean sawAltSse = false;
        for (String param : rawQuery.split("&", -1)) {
            if (param.isEmpty()) {
                continue;
            }
            if (!decodeQueryParam(param).isAltSse()) {
                return false;
            }
            sawAltSse = true;
        }
        return sawAltSse;
    }

    private static QueryParam decodeQueryParam(String param) {
        int eq = param.indexOf('=');
        String name = percentDecodeOnce(eq < 0 ? param : param.substring(0, eq));
        String value = eq < 0 ? null : percentDecodeOnce(param.substring(eq + 1));
        return new QueryParam(name, value);
    }

    /** Decodes percent-encoded UTF-8 octets exactly once, leaving malformed escapes literal. */
    public static String percentDecodeOnce(String value) {
        if (value.indexOf('%') < 0) {
            return value;
        }
        StringBuilder result = new StringBuilder(value.length());
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        for (int index = 0; index < value.length(); index++) {
            char current = value.charAt(index);
            if (current == '%' && index + 2 < value.length()) {
                int high = Character.digit(value.charAt(index + 1), 16);
                int low = Character.digit(value.charAt(index + 2), 16);
                if (high >= 0 && low >= 0 && isAsciiHex(value.charAt(index + 1))
                        && isAsciiHex(value.charAt(index + 2))) {
                    bytes.write((high << 4) | low);
                    index += 2;
                    continue;
                }
            }
            flushBytes(bytes, result);
            result.append(current);
        }
        flushBytes(bytes, result);
        return result.toString();
    }

    private static boolean isAsciiHex(char ch) {
        return (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f') || (ch >= 'A' && ch <= 'F');
    }

    private static void flushBytes(ByteArrayOutputStream bytes, StringBuilder target) {
        if (bytes.size() > 0) {
            target.append(bytes.toString(StandardCharsets.UTF_8));
            bytes.reset();
        }
    }

    private static URI parseHttpUri(String raw) {
        return validateEndpoint(null, parseUri(raw));
    }

    /** Validates any explicitly declared port against the TCP port range {@code 1..65535}. */
    private static void validateExplicitPort(URI uri) {
        String authority = uri.getRawAuthority();
        if (authority == null || authority.isEmpty()) {
            throw JaException.invalidArgument("Model endpoint must include a host: " + redactEndpoint(uri));
        }
        int at = authority.lastIndexOf('@');
        String hostAndPort = at >= 0 ? authority.substring(at + 1) : authority;
        String portText = extractPortText(uri, hostAndPort);
        if (portText != null) {
            long parsedPort = parsePortOrThrow(portText);
            if (parsedPort <= 0 || parsedPort > 65_535L) {
                throw JaException.invalidArgument(INVALID_PORT_MESSAGE);
            }
        }
        int uriPort = uri.getPort();
        if (uriPort != -1 && (uriPort <= 0 || uriPort > 65_535)) {
            throw JaException.invalidArgument(INVALID_PORT_MESSAGE);
        }
    }

    private static String extractPortText(URI uri, String hostAndPort) {
        if (hostAndPort.startsWith("[")) {
            int closing = hostAndPort.indexOf(']');
            if (closing < 0) {
                throw JaException.invalidArgument("Model endpoint host is malformed: " + redactEndpoint(uri));
            }
            if (closing + 1 >= hostAndPort.length()) {
                return null;
            }
            if (hostAndPort.charAt(closing + 1) != ':') {
                throw JaException.invalidArgument("Model endpoint port is malformed: " + redactEndpoint(uri));
            }
            return hostAndPort.substring(closing + 2);
        }
        int firstColon = hostAndPort.indexOf(':');
        if (firstColon < 0) {
            return null;
        }
        if (hostAndPort.indexOf(':', firstColon + 1) >= 0) {
            throw JaException.invalidArgument("Model endpoint host is malformed: " + redactEndpoint(uri));
        }
        return hostAndPort.substring(firstColon + 1);
    }

    private static long parsePortOrThrow(String portText) {
        if (portText.isEmpty()) {
            throw JaException.invalidArgument(INVALID_PORT_MESSAGE);
        }
        try {
            return Long.parseLong(portText);
        } catch (NumberFormatException error) {
            throw JaException.invalidArgument(INVALID_PORT_MESSAGE);
        }
    }

    private static URI parseUri(String value) {
        try {
            return URI.create(value);
        } catch (IllegalArgumentException error) {
            throw JaException.invalidArgument("Invalid model endpoint: " + redactEndpoint(value));
        }
    }

    /** Declarative metadata uniting provider, origin, credential, base URL, suffix, and capabilities. */
    private record ProtocolSpec(
            String provider,
            String officialOrigin,
            String credentialId,
            URI defaultBaseUrl,
            String suffix,
            Supplier<ModelCapabilities> officialCapabilities) {
    }

    /** Single percent-decoded query parameter pair. */
    private record QueryParam(String name, String value) {
        private boolean isAlt() {
            return "alt".equalsIgnoreCase(name);
        }

        private boolean isSseValue() {
            return "sse".equalsIgnoreCase(value);
        }

        private boolean isAltSse() {
            return isAlt() && isSseValue();
        }
    }
}
