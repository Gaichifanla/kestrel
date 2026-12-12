package io.github.kestrel.protocol.dsl;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import io.github.kestrel.config.ProxyConfig;
import io.github.kestrel.protocol.BodyStreamDecoder;
import io.netty.buffer.ByteBuf;
import io.netty.handler.codec.http.HttpResponseStatus;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Single-pass, zero-DOM DSL rule engine supporting:
 * 1) Built-in default safety rules (overridable by rule id in kestrel.yaml).
 * 2) User-defined rules scoped by cluster, index pattern, account, and exemptions.
 * 3) Dual enforcement modes: BLOCK (403) and WARN (audit log only for safe rollout).
 */
public class DslRuleEngine {

    private static final JsonFactory JSON_FACTORY = new JsonFactory();

    private static final Set<String> QUERY_NESTING_KEYWORDS = Set.of("bool", "nested", "has_child", "has_parent");
    private static final Set<String> SCRIPT_KEYWORDS = Set.of("script", "script_fields", "script_score");

    private final List<DslRule> rules;
    private final int maxSearchBodyBytes;

    public DslRuleEngine(ProxyConfig.GuardConfig config) {
        ProxyConfig.GuardConfig cfg = config != null ? config : new ProxyConfig.GuardConfig();
        this.maxSearchBodyBytes = Math.max(cfg.getMaxSearchBodyBytes(), 1024 * 1024);
        this.rules = compileRules(cfg);
    }

    public List<DslRule> getRules() {
        return rules;
    }

    public List<DslRule> selectActiveRules(String cluster, List<String> indices, String account) {
        List<DslRule> active = new ArrayList<>(rules.size());
        for (DslRule rule : rules) {
            if (rule.appliesTo(cluster, indices, account)) {
                active.add(rule);
            }
        }
        return active;
    }

    public DslEvaluationResult evaluateQueryParams(Long from, Long size, List<DslRule> activeRules) {
        if (activeRules.isEmpty() || (from == null && size == null)) {
            return DslEvaluationResult.allowed(List.of());
        }
        List<String> warnings = new ArrayList<>(2);
        long effectiveFrom = from != null ? from : 0L;
        long effectiveSize = size != null ? size : 10L;

        for (DslRule rule : activeRules) {
            if (rule.type() == DslRuleType.MAX_SIZE && size != null && rule.threshold() > 0 && size > rule.threshold()) {
                String reason = "[rule=" + rule.id() + "] Query param 'size' (" + size + ") exceeds limit (" + rule.threshold() + ")";
                if (rule.action() == RuleAction.BLOCK) {
                    return DslEvaluationResult.block(HttpResponseStatus.FORBIDDEN, rule.id(), reason, warnings);
                }
                warnings.add(reason);
            } else if (rule.type() == DslRuleType.MAX_FROM_PLUS_SIZE && rule.threshold() > 0) {
                long window = safeAdd(effectiveFrom, effectiveSize);
                if (window > rule.threshold()) {
                    String reason = "[rule=" + rule.id() + "] Deep pagination blocked in query params: 'from + size' (" + window + ") exceeds limit (" + rule.threshold() + ")";
                    if (rule.action() == RuleAction.BLOCK) {
                        return DslEvaluationResult.block(HttpResponseStatus.FORBIDDEN, rule.id(), reason, warnings);
                    }
                    warnings.add(reason);
                }
            }
        }
        return DslEvaluationResult.allowed(warnings);
    }

    public DslEvaluationResult evaluateBody(ByteBuf body, String contentEncoding, List<DslRule> activeRules) {
        if (body == null || !body.isReadable() || activeRules.isEmpty()) {
            return DslEvaluationResult.allowed(List.of());
        }
        try (InputStream in = BodyStreamDecoder.openStream(body, contentEncoding, maxSearchBodyBytes);
             JsonParser parser = JSON_FACTORY.createParser(in)) {
            return scanTokens(parser, activeRules);
        } catch (BodyStreamDecoder.UnsupportedContentEncodingException e) {
            return DslEvaluationResult.block(HttpResponseStatus.UNSUPPORTED_MEDIA_TYPE, "content-encoding", e.getMessage(), List.of());
        } catch (BodyStreamDecoder.DecompressedLimitExceededException e) {
            return DslEvaluationResult.block(HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE, "decompressed-limit", e.getMessage(), List.of());
        } catch (IOException e) {
            return DslEvaluationResult.allowed(List.of());
        }
    }

    private DslEvaluationResult scanTokens(JsonParser parser, List<DslRule> activeRules) throws IOException {
        List<String> warnings = new ArrayList<>(2);
        Set<String> warnedRuleIds = new HashSet<>(4);

        Deque<Integer> queryNestingDepths = new ArrayDeque<>(8);
        Deque<Integer> aggSectionDepths = new ArrayDeque<>(8);

        int objDepth = 0;
        long from = 0;
        long size = 10;
        boolean hasFrom = false;
        boolean hasSize = false;
        String pendingFieldName = null;

        JsonToken token;
        while ((token = parser.nextToken()) != null) {
            if (token == JsonToken.START_OBJECT) {
                objDepth++;
                if (pendingFieldName != null) {
                    if (QUERY_NESTING_KEYWORDS.contains(pendingFieldName)) {
                        queryNestingDepths.push(objDepth);
                        DslEvaluationResult hit = checkThresholdRules(DslRuleType.MAX_QUERY_DEPTH, queryNestingDepths.size(),
                                "Query nesting depth (" + queryNestingDepths.size() + ") exceeds limit", activeRules, warnings, warnedRuleIds);
                        if (hit != null) {
                            return hit;
                        }
                    } else if ("aggs".equals(pendingFieldName) || "aggregations".equals(pendingFieldName)) {
                        aggSectionDepths.push(objDepth);
                        DslEvaluationResult hit = checkThresholdRules(DslRuleType.MAX_AGG_DEPTH, aggSectionDepths.size(),
                                "Aggregation nesting depth (" + aggSectionDepths.size() + ") exceeds limit", activeRules, warnings, warnedRuleIds);
                        if (hit != null) {
                            return hit;
                        }
                    }
                    pendingFieldName = null;
                }
                continue;
            }

            if (token == JsonToken.END_OBJECT) {
                if (!queryNestingDepths.isEmpty() && queryNestingDepths.peek() == objDepth) {
                    queryNestingDepths.pop();
                }
                if (!aggSectionDepths.isEmpty() && aggSectionDepths.peek() == objDepth) {
                    aggSectionDepths.pop();
                }
                objDepth--;
                pendingFieldName = null;
                continue;
            }

            if (token != JsonToken.FIELD_NAME) {
                pendingFieldName = null;
                continue;
            }

            String fieldName = parser.currentName();
            pendingFieldName = fieldName;

            // 1. Custom FORBIDDEN_FIELD rules
            DslEvaluationResult forbiddenHit = checkForbiddenField(fieldName, activeRules, warnings, warnedRuleIds);
            if (forbiddenHit != null) {
                return forbiddenHit;
            }

            // 2. NO_SCRIPT rules (script / script_fields / script_score)
            if (SCRIPT_KEYWORDS.contains(fieldName)) {
                DslEvaluationResult scriptHit = checkBooleanRules(DslRuleType.NO_SCRIPT,
                        "Script query/field '" + fieldName + "' is forbidden", activeRules, warnings, warnedRuleIds);
                if (scriptHit != null) {
                    return scriptHit;
                }
            }

            // 3. NO_REGEXP rules
            if ("regexp".equals(fieldName)) {
                DslEvaluationResult regexpHit = checkBooleanRules(DslRuleType.NO_REGEXP,
                        "Regexp query is forbidden", activeRules, warnings, warnedRuleIds);
                if (regexpHit != null) {
                    return regexpHit;
                }
            }

            // 4. Top-level pagination: from & size
            if (objDepth == 1 && "from".equals(fieldName)) {
                pendingFieldName = null;
                JsonToken valToken = parser.nextToken();
                if (valToken != null && valToken.isNumeric()) {
                    from = readSafeLong(parser);
                    hasFrom = true;
                    DslEvaluationResult pageHit = checkPaginationRules(from, size, hasFrom, hasSize, activeRules, warnings, warnedRuleIds);
                    if (pageHit != null) {
                        return pageHit;
                    }
                }
                continue;
            }

            if (objDepth == 1 && "size".equals(fieldName)) {
                pendingFieldName = null;
                JsonToken valToken = parser.nextToken();
                if (valToken != null && valToken.isNumeric()) {
                    size = readSafeLong(parser);
                    hasSize = true;
                    DslEvaluationResult pageHit = checkPaginationRules(from, size, hasFrom, hasSize, activeRules, warnings, warnedRuleIds);
                    if (pageHit != null) {
                        return pageHit;
                    }
                }
                continue;
            }

            // 5. MAX_AGG_SIZE: "size" inside aggs / aggregations (e.g. terms.size, top_hits.size)
            if (objDepth > 1 && !aggSectionDepths.isEmpty() && "size".equals(fieldName)) {
                pendingFieldName = null;
                JsonToken valToken = parser.nextToken();
                if (valToken != null && valToken.isNumeric()) {
                    long aggSize = readSafeLong(parser);
                    DslEvaluationResult aggHit = checkThresholdRules(DslRuleType.MAX_AGG_SIZE, aggSize,
                            "Aggregation bucket 'size' (" + aggSize + ") exceeds limit", activeRules, warnings, warnedRuleIds);
                    if (aggHit != null) {
                        return aggHit;
                    }
                }
                continue;
            }

            // 6. NO_LEADING_WILDCARD
            if ("wildcard".equals(fieldName) && hasRuleType(activeRules, DslRuleType.NO_LEADING_WILDCARD)) {
                pendingFieldName = null;
                String badPattern = findLeadingWildcardPattern(parser);
                if (badPattern != null) {
                    DslEvaluationResult wcHit = checkBooleanRules(DslRuleType.NO_LEADING_WILDCARD,
                            "Leading wildcard query is forbidden: '" + badPattern + "'", activeRules, warnings, warnedRuleIds);
                    if (wcHit != null) {
                        return wcHit;
                    }
                }
            }
        }

        return DslEvaluationResult.allowed(warnings);
    }

    private static DslEvaluationResult checkPaginationRules(long from, long size, boolean hasFrom, boolean hasSize,
                                                            List<DslRule> activeRules, List<String> warnings, Set<String> warnedRuleIds) {
        if (hasSize) {
            DslEvaluationResult sizeHit = checkThresholdRules(DslRuleType.MAX_SIZE, size,
                    "Search 'size' (" + size + ") exceeds limit", activeRules, warnings, warnedRuleIds);
            if (sizeHit != null) {
                return sizeHit;
            }
        }
        if (hasFrom || hasSize) {
            long window = safeAdd(from, size);
            DslEvaluationResult windowHit = checkThresholdRules(DslRuleType.MAX_FROM_PLUS_SIZE, window,
                    "Deep pagination blocked: 'from + size' (" + window + ") exceeds limit", activeRules, warnings, warnedRuleIds);
            if (windowHit != null) {
                return windowHit;
            }
        }
        return null;
    }

    private static DslEvaluationResult checkThresholdRules(DslRuleType type, long observed, String messagePrefix,
                                                           List<DslRule> activeRules, List<String> warnings, Set<String> warnedRuleIds) {
        for (DslRule rule : activeRules) {
            if (rule.type() == type && rule.threshold() > 0 && observed > rule.threshold()) {
                String reason = "[rule=" + rule.id() + "] " + messagePrefix + " (" + rule.threshold() + ")";
                if (rule.action() == RuleAction.BLOCK) {
                    return DslEvaluationResult.block(HttpResponseStatus.FORBIDDEN, rule.id(), reason, warnings);
                }
                if (warnedRuleIds.add(rule.id())) {
                    warnings.add(reason);
                }
            }
        }
        return null;
    }

    private static DslEvaluationResult checkBooleanRules(DslRuleType type, String detail,
                                                         List<DslRule> activeRules, List<String> warnings, Set<String> warnedRuleIds) {
        for (DslRule rule : activeRules) {
            if (rule.type() == type) {
                String reason = "[rule=" + rule.id() + "] " + detail;
                if (rule.action() == RuleAction.BLOCK) {
                    return DslEvaluationResult.block(HttpResponseStatus.FORBIDDEN, rule.id(), reason, warnings);
                }
                if (warnedRuleIds.add(rule.id())) {
                    warnings.add(reason);
                }
            }
        }
        return null;
    }

    private static DslEvaluationResult checkForbiddenField(String fieldName, List<DslRule> activeRules,
                                                           List<String> warnings, Set<String> warnedRuleIds) {
        for (DslRule rule : activeRules) {
            if (rule.type() == DslRuleType.FORBIDDEN_FIELD && rule.forbiddenFields() != null && rule.forbiddenFields().contains(fieldName)) {
                String reason = "[rule=" + rule.id() + "] Forbidden DSL field '" + fieldName + "' is not allowed";
                if (rule.action() == RuleAction.BLOCK) {
                    return DslEvaluationResult.block(HttpResponseStatus.FORBIDDEN, rule.id(), reason, warnings);
                }
                if (warnedRuleIds.add(rule.id())) {
                    warnings.add(reason);
                }
            }
        }
        return null;
    }

    private static boolean hasRuleType(List<DslRule> activeRules, DslRuleType type) {
        for (DslRule rule : activeRules) {
            if (rule.type() == type) {
                return true;
            }
        }
        return false;
    }

    private static String findLeadingWildcardPattern(JsonParser parser) throws IOException {
        JsonToken next = parser.nextToken();
        if (next != JsonToken.START_OBJECT) {
            return null;
        }
        int localDepth = 1;
        String found = null;
        while (localDepth > 0) {
            JsonToken t = parser.nextToken();
            if (t == null) {
                break;
            }
            if (t == JsonToken.START_OBJECT) {
                localDepth++;
            } else if (t == JsonToken.END_OBJECT) {
                localDepth--;
            } else if (t == JsonToken.VALUE_STRING && found == null) {
                String pattern = parser.getText();
                if (pattern != null && !pattern.isEmpty() && (pattern.charAt(0) == '*' || pattern.charAt(0) == '?')) {
                    found = pattern;
                }
            }
        }
        return found;
    }

    private static long readSafeLong(JsonParser parser) {
        try {
            return parser.getLongValue();
        } catch (IOException e) {
            return Long.MAX_VALUE / 2;
        }
    }

    private static long safeAdd(long a, long b) {
        if (a > 0 && b > Long.MAX_VALUE - a) {
            return Long.MAX_VALUE;
        }
        return a + b;
    }

    private static List<DslRule> compileRules(ProxyConfig.GuardConfig cfg) {
        Map<String, DslRule> byId = new LinkedHashMap<>();

        if (cfg.isUseDefaultRules()) {
            registerDefault(byId, new DslRule("max-size", DslRuleType.MAX_SIZE, cfg.getMaxSize() > 0, RuleAction.BLOCK, List.of(), List.of(), List.of(), Set.of(), cfg.getMaxSize(), Set.of()));
            registerDefault(byId, new DslRule("max-from-plus-size", DslRuleType.MAX_FROM_PLUS_SIZE, cfg.getMaxFromPlusSize() > 0, RuleAction.BLOCK, List.of(), List.of(), List.of(), Set.of(), cfg.getMaxFromPlusSize(), Set.of()));
            registerDefault(byId, new DslRule("no-leading-wildcard", DslRuleType.NO_LEADING_WILDCARD, cfg.isBlockLeadingWildcard(), RuleAction.BLOCK, List.of(), List.of(), List.of(), Set.of(), 0, Set.of()));
            registerDefault(byId, new DslRule("no-script", DslRuleType.NO_SCRIPT, true, RuleAction.BLOCK, List.of(), List.of(), List.of(), Set.of(), 0, Set.of()));
            registerDefault(byId, new DslRule("no-regexp", DslRuleType.NO_REGEXP, true, RuleAction.BLOCK, List.of(), List.of(), List.of(), Set.of(), 0, Set.of()));
            registerDefault(byId, new DslRule("max-agg-size", DslRuleType.MAX_AGG_SIZE, true, RuleAction.BLOCK, List.of(), List.of(), List.of(), Set.of(), 1000, Set.of()));
            registerDefault(byId, new DslRule("max-query-depth", DslRuleType.MAX_QUERY_DEPTH, true, RuleAction.BLOCK, List.of(), List.of(), List.of(), Set.of(), 5, Set.of()));
            registerDefault(byId, new DslRule("max-agg-depth", DslRuleType.MAX_AGG_DEPTH, true, RuleAction.BLOCK, List.of(), List.of(), List.of(), Set.of(), 4, Set.of()));
        }

        if (cfg.getRules() != null) {
            for (ProxyConfig.DslRuleConfig rc : cfg.getRules()) {
                if (rc == null || rc.getId() == null || rc.getId().isBlank()) {
                    throw new IllegalArgumentException("Every guard.rules entry must specify a non-empty 'id'.");
                }
                DslRule base = byId.get(rc.getId());
                DslRule merged = mergeRule(base, rc);
                byId.put(merged.id(), merged);
            }
        }
        return List.copyOf(byId.values());
    }

    private static void registerDefault(Map<String, DslRule> map, DslRule rule) {
        map.put(rule.id(), rule);
    }

    private static DslRule mergeRule(DslRule base, ProxyConfig.DslRuleConfig rc) {
        DslRuleType type;
        if (rc.getType() != null && !rc.getType().isBlank()) {
            type = DslRuleType.valueOf(rc.getType().trim().toUpperCase(Locale.ROOT));
        } else if (base != null) {
            type = base.type();
        } else {
            throw new IllegalArgumentException("Custom guard rule '" + rc.getId() + "' must specify 'type'.");
        }

        boolean enabled = rc.getEnabled() != null ? rc.getEnabled() : (base == null || base.enabled());
        RuleAction action = (rc.getAction() != null && !rc.getAction().isBlank())
                ? RuleAction.valueOf(rc.getAction().trim().toUpperCase(Locale.ROOT))
                : (base != null ? base.action() : RuleAction.BLOCK);

        List<String> clusters = rc.getClusters() != null ? List.copyOf(rc.getClusters()) : (base != null ? base.clusters() : List.of());
        List<String> indices = rc.getIndices() != null ? List.copyOf(rc.getIndices()) : (base != null ? base.indices() : List.of());
        List<String> accounts = rc.getAccounts() != null ? List.copyOf(rc.getAccounts()) : (base != null ? base.accounts() : List.of());
        Set<String> exemptAccounts = rc.getExemptAccounts() != null ? Set.copyOf(rc.getExemptAccounts()) : (base != null ? base.exemptAccounts() : Set.of());

        long threshold = extractThreshold(rc.getParams(), base != null ? base.threshold() : 0L);
        Set<String> forbiddenFields = extractFields(rc.getParams(), base != null ? base.forbiddenFields() : Set.of());

        return new DslRule(rc.getId(), type, enabled, action, clusters, indices, accounts, exemptAccounts, threshold, forbiddenFields);
    }

    private static long extractThreshold(Map<String, Object> params, long fallback) {
        if (params == null || params.isEmpty()) {
            return fallback;
        }
        Object raw = params.get("maxSize");
        if (raw == null) {
            raw = params.get("maxDepth");
        }
        if (raw == null) {
            raw = params.get("maxFromPlusSize");
        }
        if (raw == null) {
            raw = params.get("threshold");
        }
        if (raw instanceof Number num) {
            return num.longValue();
        }
        if (raw instanceof String s && !s.isBlank()) {
            return Long.parseLong(s.trim());
        }
        return fallback;
    }

    @SuppressWarnings("unchecked")
    private static Set<String> extractFields(Map<String, Object> params, Set<String> fallback) {
        if (params == null || !params.containsKey("fields")) {
            return fallback;
        }
        Object raw = params.get("fields");
        if (raw instanceof List<?> list) {
            Set<String> set = new HashSet<>(list.size());
            for (Object item : list) {
                if (item != null) {
                    set.add(item.toString());
                }
            }
            return Set.copyOf(set);
        }
        return fallback;
    }
}
