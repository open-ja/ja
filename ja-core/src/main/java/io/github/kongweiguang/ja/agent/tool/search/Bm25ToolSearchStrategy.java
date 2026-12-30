/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool.search;

import io.github.kongweiguang.ja.agent.tool.ToolOrigin;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonString;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Pure-JDK field-weighted Okapi BM25 tool search strategy with zero external dependencies.
 *
 * <p>Combines Unicode identifier-aware tokenization (camelCase, PascalCase, snake_case, kebab-case,
 * and {@code __}-separated namespaces), lightweight English stop-word stripping and singularization,
 * bigram-primary CJK indexing (with a separate unigram index solely for single-character CJK
 * queries so domain bigrams always outrank scattered common characters), linear-time memoized JSON
 * Schema parameter extraction, and a bounded per-catalog index cache.
 *
 * @author kongweiguang
 */
public final class Bm25ToolSearchStrategy implements ToolSearchStrategy {
    private static final Bm25ToolSearchStrategy DEFAULT = new Bm25ToolSearchStrategy();

    private static final double K1 = 1.2;
    private static final double B = 0.75;
    private static final double NAME_HIT_WEIGHT = 3.0;
    private static final double TAG_HIT_WEIGHT = 2.0;
    private static final double ORIGIN_HIT_WEIGHT = 0.5;
    private static final double FULL_LOCAL_NAME_BONUS = 2.0;
    private static final double EXACT_MATCH_BONUS = 5.0;
    private static final int MAX_SCHEMA_DEPTH = 8;
    private static final int MAX_SCHEMA_TOKENS = 512;
    private static final int MAX_SUMMARY_LENGTH = 160;
    private static final int MAX_INDEX_CACHE_SIZE = 64;

    private static final Set<String> STOP_WORDS = Set.of(
            "a", "an", "and", "are", "as", "at", "be", "for", "from", "in",
            "is", "it", "of", "on", "or", "that", "the", "this", "to", "with");

    private static final Map<String, String> IRREGULAR_PLURALS = Map.of(
            "atlases", "atlas",
            "bonuses", "bonus",
            "buses", "bus",
            "campuses", "campus",
            "canvases", "canvas",
            "focuses", "focus",
            "gases", "gas",
            "viruses", "virus");

    private final Object cacheLock = new Object();
    private final LinkedHashMap<CatalogCacheKey, CatalogIndex> indexCache =
            new LinkedHashMap<>(32, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(
                        Map.Entry<CatalogCacheKey, CatalogIndex> eldest) {
                    return size() > MAX_INDEX_CACHE_SIZE;
                }
            };
    private final AtomicLong indexBuildCount = new AtomicLong();

    private Bm25ToolSearchStrategy() {
    }

    /** Returns the shared default BM25 search strategy instance. */
    public static Bm25ToolSearchStrategy defaults() {
        return DEFAULT;
    }

    /** Creates an isolated strategy instance for deterministic cache-behavior unit tests. */
    static Bm25ToolSearchStrategy createIsolatedForTest() {
        return new Bm25ToolSearchStrategy();
    }

    /** Returns the number of catalog index builds performed by this strategy instance. */
    long indexBuildCount() {
        return indexBuildCount.get();
    }

    /**
     * Ranks deferred tool candidates against {@code query} using exact-match priority, distinct
     * query coverage, and field-weighted Okapi BM25 over description and parameter schema text.
     */
    @Override
    public List<ToolSearchMatch> search(ToolSearchQuery query, List<ToolSearchCandidate> candidates) {
        Objects.requireNonNull(query, "query");
        Objects.requireNonNull(candidates, "candidates");
        if (candidates.isEmpty()) {
            return List.of();
        }

        List<ToolSearchCandidate> snapshot = List.copyOf(candidates);
        CatalogIndex index = resolveOrBuildIndex(snapshot);

        String normalizedQuery = query.query().trim().toLowerCase(Locale.ROOT);
        List<String> queryTerms = distinctQueryTerms(query.query());
        Set<String> queryTermSet = new LinkedHashSet<>(queryTerms);

        int docCount = index.docs.size();
        List<ScoredCandidate> scored = new ArrayList<>(docCount);
        for (IndexedCandidate doc : index.docs) {
            boolean exact = isExactMatch(normalizedQuery, doc);
            int covered = 0;
            int nameHit = 0;
            int tagHit = 0;
            int originHit = 0;
            double bm25 = 0.0;

            for (String term : queryTerms) {
                boolean singleCjk = isSingleCjkTerm(term);
                boolean inName = singleCjk
                        ? (doc.nameTokens.contains(term) || doc.nameCjkUnigrams.contains(term))
                        : doc.nameTokens.contains(term);
                boolean inTag = singleCjk
                        ? (doc.tagTokens.contains(term) || doc.tagCjkUnigrams.contains(term))
                        : doc.tagTokens.contains(term);
                boolean inOrigin = singleCjk
                        ? (doc.originTokens.contains(term) || doc.originCjkUnigrams.contains(term))
                        : doc.originTokens.contains(term);
                int tf = singleCjk
                        ? doc.textCjkUnigramFreq.getOrDefault(term, 0)
                        : doc.textTermFreq.getOrDefault(term, 0);
                if (inName || inTag || inOrigin || tf > 0) {
                    covered++;
                }
                if (inName) {
                    nameHit++;
                }
                if (inTag) {
                    tagHit++;
                }
                if (inOrigin) {
                    originHit++;
                }
                double avgLength = singleCjk ? index.avgCjkUnigramLength : index.avgDocLength;
                if (tf > 0 && avgLength > 0.0) {
                    int docLength = singleCjk ? doc.cjkUnigramLength : doc.textLength;
                    int df = singleCjk
                            ? index.cjkUnigramDocFreq.getOrDefault(term, 0)
                            : index.docFreq.getOrDefault(term, 0);
                    double idf = Math.log(1.0 + (docCount - df + 0.5) / (df + 0.5));
                    double denominator = tf + K1 * (1.0 - B + B * (docLength / avgLength));
                    bm25 += idf * ((tf * (K1 + 1.0)) / denominator);
                }
            }

            if (covered == 0 && !exact) {
                continue;
            }

            boolean fullLocalNameMatch = matchesAllTokens(doc.localNameTokens, queryTermSet)
                    || matchesAllTokens(doc.mcpRemoteNameTokens, queryTermSet);
            double score = nameHit * NAME_HIT_WEIGHT
                    + tagHit * TAG_HIT_WEIGHT
                    + originHit * ORIGIN_HIT_WEIGHT
                    + bm25
                    + (fullLocalNameMatch ? FULL_LOCAL_NAME_BONUS : 0.0)
                    + (exact ? EXACT_MATCH_BONUS : 0.0);
            scored.add(new ScoredCandidate(doc.candidate, exact, covered, score));
        }

        if (scored.isEmpty()) {
            return List.of();
        }

        scored.sort((left, right) -> {
            int exactCmp = Boolean.compare(right.exact, left.exact);
            if (exactCmp != 0) {
                return exactCmp;
            }
            int coveredCmp = Integer.compare(right.covered, left.covered);
            if (coveredCmp != 0) {
                return coveredCmp;
            }
            int scoreCmp = Double.compare(right.score, left.score);
            if (scoreCmp != 0) {
                return scoreCmp;
            }
            return left.candidate.name().compareTo(right.candidate.name());
        });

        int limit = Math.min(query.limit(), scored.size());
        List<ToolSearchMatch> matches = new ArrayList<>(limit);
        for (int i = 0; i < limit; i++) {
            ScoredCandidate item = scored.get(i);
            matches.add(new ToolSearchMatch(
                    item.candidate.name(), item.score, summarize(item.candidate.description())));
        }
        return List.copyOf(matches);
    }

    /** Looks up a pre-tokenized catalog index or builds and caches it outside the cache lock. */
    private CatalogIndex resolveOrBuildIndex(List<ToolSearchCandidate> candidates) {
        CatalogCacheKey key = new CatalogCacheKey(candidates);
        synchronized (cacheLock) {
            CatalogIndex cached = indexCache.get(key);
            if (cached != null) {
                return cached;
            }
        }
        CatalogIndex built = buildCatalogIndex(candidates);
        indexBuildCount.incrementAndGet();
        synchronized (cacheLock) {
            CatalogIndex existing = indexCache.get(key);
            if (existing != null) {
                return existing;
            }
            indexCache.put(key, built);
            return built;
        }
    }

    /** Pre-tokenizes every candidate and computes corpus-level document frequencies once. */
    private static CatalogIndex buildCatalogIndex(List<ToolSearchCandidate> candidates) {
        List<IndexedCandidate> indexed = new ArrayList<>(candidates.size());
        Map<String, Integer> docFreq = new HashMap<>();
        Map<String, Integer> cjkUnigramDocFreq = new HashMap<>();
        long totalTextLength = 0L;
        long totalCjkUnigramLength = 0L;

        for (ToolSearchCandidate candidate : candidates) {
            Objects.requireNonNull(candidate, "candidate");
            IndexedCandidate doc = indexCandidate(candidate);
            indexed.add(doc);
            totalTextLength += doc.textLength;
            totalCjkUnigramLength += doc.cjkUnigramLength;
            for (String term : doc.textTermFreq.keySet()) {
                docFreq.merge(term, 1, Integer::sum);
            }
            for (String term : doc.textCjkUnigramFreq.keySet()) {
                cjkUnigramDocFreq.merge(term, 1, Integer::sum);
            }
        }

        int docCount = indexed.size();
        return new CatalogIndex(
                List.copyOf(indexed),
                Map.copyOf(docFreq),
                Map.copyOf(cjkUnigramDocFreq),
                totalTextLength / (double) docCount,
                totalCjkUnigramLength / (double) docCount);
    }

    /** Indexes all searchable fields of one candidate into normalized token sets and frequencies. */
    private static IndexedCandidate indexCandidate(ToolSearchCandidate candidate) {
        String trimmedName = candidate.name().trim();
        String normalizedName = trimmedName.toLowerCase(Locale.ROOT);
        int normalizedDoubleUnderscore = normalizedName.lastIndexOf("__");
        String suffix = normalizedDoubleUnderscore >= 0
                && normalizedDoubleUnderscore + 2 < normalizedName.length()
                ? normalizedName.substring(normalizedDoubleUnderscore + 2)
                : null;
        int trimmedDoubleUnderscore = trimmedName.lastIndexOf("__");
        String localNameRaw = trimmedDoubleUnderscore >= 0
                && trimmedDoubleUnderscore + 2 < trimmedName.length()
                ? trimmedName.substring(trimmedDoubleUnderscore + 2)
                : trimmedName;

        Set<String> nameTokens = new LinkedHashSet<>(tokenize(trimmedName));
        Set<String> nameCjkUnigrams = extractCjkUnigramSet(trimmedName);
        Set<String> localNameTokens = new LinkedHashSet<>(tokenize(localNameRaw));

        Set<String> tagTokens = new LinkedHashSet<>();
        Set<String> tagCjkUnigrams = new LinkedHashSet<>();
        for (String tag : candidate.tags()) {
            tagTokens.addAll(tokenize(tag));
            collectCjkUnigrams(tag, tagCjkUnigrams);
        }

        Set<String> originTokens = new LinkedHashSet<>();
        Set<String> originCjkUnigrams = new LinkedHashSet<>();
        String mcpRemoteNormalized = null;
        Set<String> mcpRemoteTokens = Set.of();
        ToolOrigin origin = candidate.origin();
        if (origin instanceof ToolOrigin.Mcp mcp) {
            originTokens.addAll(tokenize(mcp.serverId()));
            collectCjkUnigrams(mcp.serverId(), originCjkUnigrams);
            List<String> remoteTokens = tokenize(mcp.remoteToolName());
            originTokens.addAll(remoteTokens);
            collectCjkUnigrams(mcp.remoteToolName(), originCjkUnigrams);
            mcpRemoteNormalized = mcp.remoteToolName().trim().toLowerCase(Locale.ROOT);
            mcpRemoteTokens = new LinkedHashSet<>(remoteTokens);
        } else if (origin instanceof ToolOrigin.Extension extension) {
            originTokens.addAll(tokenize(extension.extensionId()));
            collectCjkUnigrams(extension.extensionId(), originCjkUnigrams);
        }

        List<String> textTokens = new ArrayList<>();
        List<String> textCjkUnigrams = new ArrayList<>();
        textTokens.addAll(tokenize(candidate.description()));
        collectCjkUnigrams(candidate.description(), textCjkUnigrams);
        extractSchemaTokens(candidate.parametersSchema(), textTokens, textCjkUnigrams);

        Map<String, Integer> termFreq = new HashMap<>();
        for (String token : textTokens) {
            termFreq.merge(token, 1, Integer::sum);
        }
        Map<String, Integer> cjkUnigramFreq = new HashMap<>();
        for (String unigram : textCjkUnigrams) {
            cjkUnigramFreq.merge(unigram, 1, Integer::sum);
        }

        return new IndexedCandidate(
                candidate,
                normalizedName,
                suffix,
                mcpRemoteNormalized,
                Set.copyOf(nameTokens),
                Set.copyOf(nameCjkUnigrams),
                Set.copyOf(localNameTokens),
                Set.copyOf(mcpRemoteTokens),
                Set.copyOf(tagTokens),
                Set.copyOf(tagCjkUnigrams),
                Set.copyOf(originTokens),
                Set.copyOf(originCjkUnigrams),
                Map.copyOf(termFreq),
                textTokens.size(),
                Map.copyOf(cjkUnigramFreq),
                textCjkUnigrams.size());
    }

    /** Checks whether the normalized query matches the full tool name, {@code __} suffix, or MCP remote name. */
    private static boolean isExactMatch(String normalizedQuery, IndexedCandidate doc) {
        if (doc.normalizedName.equals(normalizedQuery)) {
            return true;
        }
        if (doc.suffix != null && doc.suffix.equals(normalizedQuery)) {
            return true;
        }
        return doc.mcpRemoteNormalized != null && doc.mcpRemoteNormalized.equals(normalizedQuery);
    }

    /** Returns {@code true} when a non-empty local identifier token set is fully covered by the query. */
    private static boolean matchesAllTokens(Set<String> requiredTokens, Set<String> queryTerms) {
        return !requiredTokens.isEmpty() && queryTerms.containsAll(requiredTokens);
    }

    /** Produces distinct normalized query terms, falling back to raw terms when all tokens are stop words. */
    private static List<String> distinctQueryTerms(String rawQuery) {
        List<String> filtered = tokenize(rawQuery, true);
        List<String> effective = filtered.isEmpty() ? tokenize(rawQuery, false) : filtered;
        return List.copyOf(new LinkedHashSet<>(effective));
    }

    /** Tokenizes text with stop-word stripping enabled. */
    static List<String> tokenize(String text) {
        return tokenize(text, true);
    }

    /**
     * Tokenizes Unicode letter/digit identifiers (camelCase/PascalCase/separators) and CJK runs
     * (bigrams for multi-character runs; single unigrams only for 1-character runs) so domain
     * bigrams never lose to scattered common CJK characters.
     */
    private static List<String> tokenize(String text, boolean stripStopWords) {
        if (text == null || text.isBlank()) {
            return List.of();
        }
        List<String> tokens = new ArrayList<>();
        int length = text.length();
        int index = 0;
        while (index < length) {
            int codePoint = text.codePointAt(index);
            if (isWordChar(codePoint)) {
                int start = index;
                while (index < length) {
                    int current = text.codePointAt(index);
                    if (!isWordChar(current)) {
                        break;
                    }
                    index += Character.charCount(current);
                }
                emitWordSubtokens(text, start, index, stripStopWords, tokens);
            } else if (isCjk(codePoint)) {
                List<String> cjkChars = new ArrayList<>();
                while (index < length) {
                    int current = text.codePointAt(index);
                    if (!isCjk(current)) {
                        break;
                    }
                    cjkChars.add(new String(Character.toChars(current)));
                    index += Character.charCount(current);
                }
                if (cjkChars.size() == 1) {
                    tokens.add(cjkChars.getFirst());
                } else {
                    for (int pos = 0; pos + 1 < cjkChars.size(); pos++) {
                        tokens.add(cjkChars.get(pos) + cjkChars.get(pos + 1));
                    }
                }
            } else {
                index += Character.charCount(codePoint);
            }
        }
        return tokens;
    }

    /** Splits one Unicode word chunk on camelCase/PascalCase boundaries, normalizes, and singularizes. */
    private static void emitWordSubtokens(
            String text, int start, int end, boolean stripStopWords, List<String> out) {
        int partStart = start;
        int prevCp = text.codePointAt(start);
        int pos = start + Character.charCount(prevCp);
        while (pos < end) {
            int currCp = text.codePointAt(pos);
            int nextPos = pos + Character.charCount(currCp);
            boolean lowerOrDigitToUpper =
                    (Character.isLowerCase(prevCp) || Character.isDigit(prevCp))
                            && Character.isUpperCase(currCp);
            boolean acronymBoundary = nextPos < end
                    && Character.isUpperCase(prevCp)
                    && Character.isUpperCase(currCp)
                    && Character.isLowerCase(text.codePointAt(nextPos));
            if (lowerOrDigitToUpper || acronymBoundary) {
                emitNormalizedWordToken(text.substring(partStart, pos), stripStopWords, out);
                partStart = pos;
            }
            prevCp = currCp;
            pos = nextPos;
        }
        emitNormalizedWordToken(text.substring(partStart, end), stripStopWords, out);
    }

    /** Lowercases, optionally strips English stop words, and applies conservative singularization. */
    private static void emitNormalizedWordToken(
            String raw, boolean stripStopWords, List<String> out) {
        String lower = raw.toLowerCase(Locale.ROOT);
        if (lower.isEmpty()) {
            return;
        }
        if (stripStopWords && STOP_WORDS.contains(lower)) {
            return;
        }
        out.add(singularize(lower));
    }

    /**
     * Applies conservative English singularization while protecting words ending in
     * {@code ss}/{@code us}/{@code is}/{@code ias} and normalizing {@code -tuses}/{@code -iases}
     * plurals ({@code statuses -> status}, {@code aliases -> alias}) without mangling
     * {@code databases}/{@code cases}/{@code leases}.
     */
    private static String singularize(String token) {
        int length = token.length();
        if (length <= 3) {
            return token;
        }
        String irregular = IRREGULAR_PLURALS.get(token);
        if (irregular != null) {
            return irregular;
        }
        if (token.endsWith("ies")) {
            return token.substring(0, length - 3) + "y";
        }
        if (length > 4 && (token.endsWith("sses")
                || token.endsWith("shes")
                || token.endsWith("xes")
                || token.endsWith("zes")
                || token.endsWith("tches")
                || token.endsWith("rches")
                || token.endsWith("nches")
                || token.endsWith("tuses")
                || token.endsWith("iases"))) {
            return token.substring(0, length - 2);
        }
        if (token.endsWith("s")
                && !token.endsWith("ss")
                && !token.endsWith("us")
                && !token.endsWith("is")
                && !token.endsWith("ias")) {
            return token.substring(0, length - 1);
        }
        return token;
    }

    /** Collects individual CJK characters from {@code text} into a deduplicated set. */
    private static Set<String> extractCjkUnigramSet(String text) {
        if (text == null || text.isBlank()) {
            return Set.of();
        }
        Set<String> unigrams = new LinkedHashSet<>();
        collectCjkUnigrams(text, unigrams);
        return unigrams.isEmpty() ? Set.of() : unigrams;
    }

    /** Appends every CJK code point in {@code text} into {@code out} for 1-char query lookup. */
    private static void collectCjkUnigrams(String text, Collection<String> out) {
        if (text == null || text.isBlank()) {
            return;
        }
        int length = text.length();
        int index = 0;
        while (index < length) {
            int codePoint = text.codePointAt(index);
            if (isCjk(codePoint)) {
                out.add(new String(Character.toChars(codePoint)));
            }
            index += Character.charCount(codePoint);
        }
    }

    /** Returns whether {@code term} consists of exactly one CJK code point. */
    private static boolean isSingleCjkTerm(String term) {
        return !term.isEmpty()
                && term.codePointCount(0, term.length()) == 1
                && isCjk(term.codePointAt(0));
    }

    /** Extracts parameter names, descriptions, titles, and enum values from a JSON Schema safely. */
    private static void extractSchemaTokens(
            JsonObject rootSchema, List<String> out, List<String> cjkUnigramsOut) {
        if (rootSchema == null || rootSchema.size() == 0) {
            return;
        }
        // Memoize visited schema objects and $ref targets for the entire candidate (never removed
        // on exit) so shared DAG $defs subgraphs stay O(V + E) and never inflate term frequencies.
        Set<JsonObject> visitedObjects = Collections.newSetFromMap(new IdentityHashMap<>());
        Set<String> visitedRefs = new HashSet<>();
        int[] schemaTokenCount = new int[1];
        int[] schemaCjkUnigramCount = new int[1];
        collectSchemaTokens(
                rootSchema,
                rootSchema,
                0,
                visitedObjects,
                visitedRefs,
                schemaTokenCount,
                schemaCjkUnigramCount,
                out,
                cjkUnigramsOut);
    }

    /** Traverses nested schema nodes with strict depth, token, and permanent DAG memoization guards. */
    private static void collectSchemaTokens(
            JsonObject root,
            JsonObject current,
            int depth,
            Set<JsonObject> visitedObjects,
            Set<String> visitedRefs,
            int[] schemaTokenCount,
            int[] schemaCjkUnigramCount,
            List<String> out,
            List<String> cjkUnigramsOut) {
        if (depth > MAX_SCHEMA_DEPTH
                || schemaTokenCount[0] >= MAX_SCHEMA_TOKENS
                || !visitedObjects.add(current)) {
            return;
        }
        JsonValue refValue = current.get("$ref");
        if (refValue instanceof JsonString refString && visitedRefs.add(refString.value())) {
            JsonObject resolved = resolveLocalRef(root, refString.value());
            if (resolved != null) {
                // Transparent $ref substitution is permanently cycle-guarded by visitedRefs/visitedObjects
                // and should not double-count structural property nesting depth.
                collectSchemaTokens(
                        root,
                        resolved,
                        depth,
                        visitedObjects,
                        visitedRefs,
                        schemaTokenCount,
                        schemaCjkUnigramCount,
                        out,
                        cjkUnigramsOut);
            }
        }

        appendBoundedTokens(
                current.get("title"), schemaTokenCount, schemaCjkUnigramCount, out, cjkUnigramsOut);
        appendBoundedTokens(
                current.get("description"),
                schemaTokenCount,
                schemaCjkUnigramCount,
                out,
                cjkUnigramsOut);

        JsonValue enumValue = current.get("enum");
        if (enumValue instanceof JsonArray enumArray) {
            for (JsonValue item : enumArray.values()) {
                appendBoundedTokens(
                        item, schemaTokenCount, schemaCjkUnigramCount, out, cjkUnigramsOut);
            }
        }

        JsonValue propertiesValue = current.get("properties");
        if (propertiesValue instanceof JsonObject properties) {
            for (Map.Entry<String, JsonValue> entry : properties.fields().entrySet()) {
                if (schemaTokenCount[0] >= MAX_SCHEMA_TOKENS) {
                    break;
                }
                appendBoundedText(
                        entry.getKey(),
                        schemaTokenCount,
                        schemaCjkUnigramCount,
                        out,
                        cjkUnigramsOut);
                if (entry.getValue() instanceof JsonObject propertySchema) {
                    collectSchemaTokens(
                            root,
                            propertySchema,
                            depth + 1,
                            visitedObjects,
                            visitedRefs,
                            schemaTokenCount,
                            schemaCjkUnigramCount,
                            out,
                            cjkUnigramsOut);
                }
            }
        }

        JsonValue itemsValue = current.get("items");
        if (itemsValue instanceof JsonObject itemSchema) {
            collectSchemaTokens(
                    root,
                    itemSchema,
                    depth + 1,
                    visitedObjects,
                    visitedRefs,
                    schemaTokenCount,
                    schemaCjkUnigramCount,
                    out,
                    cjkUnigramsOut);
        } else if (itemsValue instanceof JsonArray itemArray) {
            for (JsonValue element : itemArray.values()) {
                if (element instanceof JsonObject elementSchema) {
                    collectSchemaTokens(
                            root,
                            elementSchema,
                            depth + 1,
                            visitedObjects,
                            visitedRefs,
                            schemaTokenCount,
                            schemaCjkUnigramCount,
                            out,
                            cjkUnigramsOut);
                }
            }
        }

        JsonValue additionalProperties = current.get("additionalProperties");
        if (additionalProperties instanceof JsonObject additionalSchema) {
            collectSchemaTokens(
                    root,
                    additionalSchema,
                    depth + 1,
                    visitedObjects,
                    visitedRefs,
                    schemaTokenCount,
                    schemaCjkUnigramCount,
                    out,
                    cjkUnigramsOut);
        }

        for (String combiner : List.of("anyOf", "oneOf", "allOf")) {
            JsonValue combined = current.get(combiner);
            if (combined instanceof JsonArray branches) {
                for (JsonValue branch : branches.values()) {
                    if (branch instanceof JsonObject branchSchema) {
                        collectSchemaTokens(
                                root,
                                branchSchema,
                                depth + 1,
                                visitedObjects,
                                visitedRefs,
                                schemaTokenCount,
                                schemaCjkUnigramCount,
                                out,
                                cjkUnigramsOut);
                    }
                }
            }
        }
    }

    /** Resolves an internal RFC 6901 JSON Pointer {@code #/...} preserving empty key segments. */
    private static JsonObject resolveLocalRef(JsonObject root, String ref) {
        if (!ref.startsWith("#/")) {
            return null;
        }
        String[] segments = ref.substring(2).split("/", -1);
        JsonValue cursor = root;
        for (String segment : segments) {
            if (!(cursor instanceof JsonObject obj)) {
                return null;
            }
            String decoded = segment.replace("~1", "/").replace("~0", "~");
            cursor = obj.get(decoded);
            if (cursor == null) {
                return null;
            }
        }
        return cursor instanceof JsonObject target ? target : null;
    }

    /** Tokenizes a JSON string node if present while enforcing {@link #MAX_SCHEMA_TOKENS}. */
    private static void appendBoundedTokens(
            JsonValue value,
            int[] schemaTokenCount,
            int[] schemaCjkUnigramCount,
            List<String> out,
            List<String> cjkUnigramsOut) {
        if (value instanceof JsonString string) {
            appendBoundedText(
                    string.value(), schemaTokenCount, schemaCjkUnigramCount, out, cjkUnigramsOut);
        }
    }

    /** Appends tokenized text into {@code out} up to {@link #MAX_SCHEMA_TOKENS}. */
    private static void appendBoundedText(
            String text,
            int[] schemaTokenCount,
            int[] schemaCjkUnigramCount,
            List<String> out,
            List<String> cjkUnigramsOut) {
        if (schemaTokenCount[0] >= MAX_SCHEMA_TOKENS || text == null || text.isBlank()) {
            return;
        }
        List<String> tokens = tokenize(text);
        int remaining = MAX_SCHEMA_TOKENS - schemaTokenCount[0];
        int count = Math.min(remaining, tokens.size());
        for (int index = 0; index < count; index++) {
            out.add(tokens.get(index));
        }
        schemaTokenCount[0] += count;
        if (count > 0 && schemaCjkUnigramCount[0] < MAX_SCHEMA_TOKENS) {
            List<String> unigrams = new ArrayList<>();
            collectCjkUnigrams(text, unigrams);
            int uRemaining = MAX_SCHEMA_TOKENS - schemaCjkUnigramCount[0];
            int uCount = Math.min(uRemaining, unigrams.size());
            for (int index = 0; index < uCount; index++) {
                cjkUnigramsOut.add(unigrams.get(index));
            }
            schemaCjkUnigramCount[0] += uCount;
        }
    }

    /** Collapses multiline descriptions into one bounded line suitable for concise tool listings. */
    static String summarize(String description) {
        if (description == null || description.isBlank()) {
            return "";
        }
        String collapsed = description.trim().replaceAll("\\s+", " ");
        if (collapsed.length() <= MAX_SUMMARY_LENGTH) {
            return collapsed;
        }
        return collapsed.substring(0, MAX_SUMMARY_LENGTH - 3) + "...";
    }

    /** Returns whether the Unicode code point is a non-CJK letter or digit. */
    private static boolean isWordChar(int codePoint) {
        return Character.isLetterOrDigit(codePoint) && !isCjk(codePoint);
    }

    /** Returns whether the Unicode code point belongs to a CJK ideographic or syllabic script. */
    private static boolean isCjk(int codePoint) {
        Character.UnicodeScript script = Character.UnicodeScript.of(codePoint);
        return script == Character.UnicodeScript.HAN
                || script == Character.UnicodeScript.HIRAGANA
                || script == Character.UnicodeScript.KATAKANA
                || script == Character.UnicodeScript.HANGUL;
    }

    /**
     * O(N) cache key comparing candidate metadata and schema object identity so DAG schemas never
     * trigger exponential structural hashing during cache lookups.
     */
    private static final class CatalogCacheKey {
        private final List<ToolSearchCandidate> candidates;
        private final int hashCode;

        private CatalogCacheKey(List<ToolSearchCandidate> candidates) {
            this.candidates = candidates;
            int hash = 1;
            for (ToolSearchCandidate candidate : candidates) {
                hash = 31 * hash + candidate.name().hashCode();
                hash = 31 * hash + candidate.description().hashCode();
                hash = 31 * hash + System.identityHashCode(candidate.parametersSchema());
                hash = 31 * hash + candidate.origin().hashCode();
                hash = 31 * hash + candidate.tags().hashCode();
            }
            this.hashCode = hash;
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }
            if (!(other instanceof CatalogCacheKey that)
                    || this.hashCode != that.hashCode
                    || this.candidates.size() != that.candidates.size()) {
                return false;
            }
            for (int index = 0; index < candidates.size(); index++) {
                ToolSearchCandidate left = candidates.get(index);
                ToolSearchCandidate right = that.candidates.get(index);
                if (left == right) {
                    continue;
                }
                if (left.parametersSchema() != right.parametersSchema()
                        || !left.name().equals(right.name())
                        || !left.description().equals(right.description())
                        || !left.origin().equals(right.origin())
                        || !left.tags().equals(right.tags())) {
                    return false;
                }
            }
            return true;
        }

        @Override
        public int hashCode() {
            return hashCode;
        }
    }

    /** Cached pre-tokenized corpus index reused across repeated searches over the same catalog. */
    private record CatalogIndex(
            List<IndexedCandidate> docs,
            Map<String, Integer> docFreq,
            Map<String, Integer> cjkUnigramDocFreq,
            double avgDocLength,
            double avgCjkUnigramLength) {
    }

    /** Pre-tokenized candidate metadata for one search pass. */
    private record IndexedCandidate(
            ToolSearchCandidate candidate,
            String normalizedName,
            String suffix,
            String mcpRemoteNormalized,
            Set<String> nameTokens,
            Set<String> nameCjkUnigrams,
            Set<String> localNameTokens,
            Set<String> mcpRemoteNameTokens,
            Set<String> tagTokens,
            Set<String> tagCjkUnigrams,
            Set<String> originTokens,
            Set<String> originCjkUnigrams,
            Map<String, Integer> textTermFreq,
            int textLength,
            Map<String, Integer> textCjkUnigramFreq,
            int cjkUnigramLength) {
    }

    /** Ranked candidate carrying explicit tie-break keys. */
    private record ScoredCandidate(
            ToolSearchCandidate candidate,
            boolean exact,
            int covered,
            double score) {
    }
}
