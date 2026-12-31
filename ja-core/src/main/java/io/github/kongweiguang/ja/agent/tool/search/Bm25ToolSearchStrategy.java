/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool.search;

import io.github.kongweiguang.ja.agent.tool.ToolOrigin;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Minimal pure-JDK keyword and Okapi BM25 default {@link ToolSearchStrategy}.
 *
 * <p>Uses lowercase Unicode letter/digit tokenization, exact name/alias/suffix matching, weighted
 * name/tag/origin/parameter hits, and simple BM25 over description text with deterministic
 * tie-breaking. Supply a custom {@link ToolSearchStrategy} for stemming, CJK n-grams, synonyms,
 * or vector retrieval.
 *
 * @author kongweiguang
 */
public final class Bm25ToolSearchStrategy implements ToolSearchStrategy {
    private static final Bm25ToolSearchStrategy DEFAULT = new Bm25ToolSearchStrategy();
    private static final double K1 = 1.2;
    private static final double B = 0.75;
    private static final double EXACT_BONUS = 5.0;
    private static final double NAME_WEIGHT = 3.0;
    private static final double TAG_WEIGHT = 2.0;
    private static final double SECONDARY_WEIGHT = 0.5;
    private static final int MAX_SUMMARY_LENGTH = 160;
    private static final Comparator<Scored> ORDER = Comparator
            .comparing(Scored::exact).reversed()
            .thenComparing(Comparator.comparingInt(Scored::covered).reversed())
            .thenComparing(Comparator.comparingDouble(Scored::score).reversed())
            .thenComparing(scored -> scored.candidate().name());

    private Bm25ToolSearchStrategy() {
    }

    /** Returns the shared default BM25 search strategy instance. */
    public static Bm25ToolSearchStrategy defaults() {
        return DEFAULT;
    }

    /** Ranks deferred tool candidates using exact-name priority, coverage, and BM25 scoring. */
    @Override
    public List<ToolSearchMatch> search(ToolSearchQuery query, List<ToolSearchCandidate> candidates) {
        Objects.requireNonNull(query, "query");
        Objects.requireNonNull(candidates, "candidates");
        if (candidates.isEmpty()) {
            return List.of();
        }
        List<Doc> docs = new ArrayList<>(candidates.size());
        Map<String, Integer> docFreq = new HashMap<>();
        long totalLen = 0L;
        for (ToolSearchCandidate candidate : candidates) {
            Doc doc = index(Objects.requireNonNull(candidate, "candidate"));
            docs.add(doc);
            totalLen += doc.descLen();
            doc.descFreq().keySet().forEach(term -> docFreq.merge(term, 1, Integer::sum));
        }
        double avgLen = totalLen / (double) docs.size();
        String normQuery = query.query().trim().toLowerCase(Locale.ROOT);
        Set<String> terms = new LinkedHashSet<>(tokenize(normQuery));
        List<Scored> scored = new ArrayList<>(docs.size());
        for (Doc doc : docs) {
            boolean exact = doc.matchesExact(normQuery);
            int covered = 0;
            double score = exact ? EXACT_BONUS : 0.0;
            for (String term : terms) {
                boolean inName = doc.nameTokens().contains(term);
                boolean inTag = doc.tagTokens().contains(term);
                boolean inSecondary = doc.secondaryTokens().contains(term);
                int tf = doc.descFreq().getOrDefault(term, 0);
                if (inName || inTag || inSecondary || tf > 0) {
                    covered++;
                }
                score += (inName ? NAME_WEIGHT : 0.0)
                        + (inTag ? TAG_WEIGHT : 0.0)
                        + (inSecondary ? SECONDARY_WEIGHT : 0.0);
                if (tf > 0 && avgLen > 0.0) {
                    int df = docFreq.getOrDefault(term, 0);
                    double idf = Math.log(1.0 + (docs.size() - df + 0.5) / (df + 0.5));
                    score += idf * ((tf * (K1 + 1.0)) / (tf + K1 * (1.0 - B + B * (doc.descLen() / avgLen))));
                }
            }
            if (covered > 0 || exact) {
                scored.add(new Scored(doc.candidate(), exact, covered, score));
            }
        }
        if (scored.isEmpty()) {
            return List.of();
        }
        scored.sort(ORDER);
        return scored.stream()
                .limit(query.limit())
                .map(s -> new ToolSearchMatch(s.candidate().name(), s.score(), summarize(s.candidate().description())))
                .toList();
    }

    /** Splits text into lowercase Unicode letter/digit tokens. */
    static List<String> tokenize(String text) {
        if (text == null || text.isBlank()) {
            return List.of();
        }
        String lower = text.toLowerCase(Locale.ROOT);
        List<String> tokens = new ArrayList<>();
        for (int i = 0; i < lower.length(); ) {
            int cp = lower.codePointAt(i);
            if (!Character.isLetterOrDigit(cp)) {
                i += Character.charCount(cp);
                continue;
            }
            int start = i;
            while (i < lower.length()) {
                int cur = lower.codePointAt(i);
                if (!Character.isLetterOrDigit(cur)) {
                    break;
                }
                i += Character.charCount(cur);
            }
            tokens.add(lower.substring(start, i));
        }
        return tokens;
    }

    /** Collapses multiline descriptions into one bounded line suitable for concise tool listings. */
    static String summarize(String description) {
        if (description == null || description.isBlank()) {
            return "";
        }
        String collapsed = description.trim().replaceAll("\\s+", " ");
        return collapsed.length() <= MAX_SUMMARY_LENGTH
                ? collapsed
                : collapsed.substring(0, MAX_SUMMARY_LENGTH - 3) + "...";
    }

    private static Doc index(ToolSearchCandidate candidate) {
        String normName = candidate.name().trim().toLowerCase(Locale.ROOT);
        int sep = normName.lastIndexOf("__");
        String suffix = (sep >= 0 && sep + 2 < normName.length()) ? normName.substring(sep + 2) : null;
        Set<String> tagTokens = new LinkedHashSet<>();
        candidate.tags().forEach(tag -> tagTokens.addAll(tokenize(tag)));
        Set<String> secondary = new LinkedHashSet<>();
        String mcpRemote = null;
        if (candidate.origin() instanceof ToolOrigin.Mcp mcp) {
            secondary.addAll(tokenize(mcp.serverId()));
            secondary.addAll(tokenize(mcp.remoteToolName()));
            mcpRemote = mcp.remoteToolName().trim().toLowerCase(Locale.ROOT);
        } else if (candidate.origin() instanceof ToolOrigin.Extension ext) {
            secondary.addAll(tokenize(ext.extensionId()));
        }
        if (candidate.parametersSchema().get("properties") instanceof JsonObject props) {
            props.fields().keySet().forEach(key -> secondary.addAll(tokenize(key)));
        }
        List<String> descTokens = tokenize(candidate.description());
        Map<String, Integer> descFreq = new HashMap<>();
        descTokens.forEach(token -> descFreq.merge(token, 1, Integer::sum));
        return new Doc(
                candidate, normName, suffix, mcpRemote,
                Set.copyOf(tokenize(normName)), tagTokens, secondary, descFreq, descTokens.size());
    }

    private record Doc(
            ToolSearchCandidate candidate, String normName, String suffix, String mcpRemote,
            Set<String> nameTokens, Set<String> tagTokens, Set<String> secondaryTokens,
            Map<String, Integer> descFreq, int descLen) {
        boolean matchesExact(String query) {
            return normName.equals(query)
                    || (suffix != null && suffix.equals(query))
                    || (mcpRemote != null && mcpRemote.equals(query));
        }
    }

    private record Scored(ToolSearchCandidate candidate, boolean exact, int covered, double score) {
    }
}
