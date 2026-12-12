package io.github.kestrel.protocol.dsl;

import io.github.kestrel.config.ProxyConfig;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DslRuleEngineTest {

    @Test
    void shouldBlockDefaultScriptRegexpAndOversizedAggBucket() {
        DslRuleEngine engine = new DslRuleEngine(new ProxyConfig.GuardConfig());
        List<DslRule> active = engine.selectActiveRules("es8", List.of("orders-2026"), "app1");

        // 1. script_fields blocked by default no-script rule
        DslEvaluationResult scriptRes = eval(engine, active, """
                {"query":{"match_all":{}},"script_fields":{"x":{"script":"doc['a'].value * 2"}}}
                """);
        assertTrue(scriptRes.blocked());
        assertEquals("no-script", scriptRes.blockedRuleId());

        // 2. regexp blocked by default no-regexp rule
        DslEvaluationResult regexpRes = eval(engine, active, """
                {"query":{"regexp":{"name":".*admin.*"}}}
                """);
        assertTrue(regexpRes.blocked());
        assertEquals("no-regexp", regexpRes.blockedRuleId());

        // 3. oversized terms agg bucket blocked by default max-agg-size (1000)
        DslEvaluationResult aggRes = eval(engine, active, """
                {"size":0,"aggs":{"by_user":{"terms":{"field":"user_id","size":5000}}}}
                """);
        assertTrue(aggRes.blocked());
        assertEquals("max-agg-size", aggRes.blockedRuleId());

        // 4. safe agg bucket allowed
        DslEvaluationResult safeAgg = eval(engine, active, """
                {"size":0,"aggs":{"by_user":{"terms":{"field":"user_id","size":100}}}}
                """);
        assertFalse(safeAgg.blocked());
    }

    @Test
    void shouldBlockFourLevelNestedQueryAndAggregationWhenMaxDepthIsThree() {
        ProxyConfig.GuardConfig cfg = new ProxyConfig.GuardConfig();

        ProxyConfig.DslRuleConfig queryDepthRule = new ProxyConfig.DslRuleConfig();
        queryDepthRule.setId("max-query-depth");
        queryDepthRule.setParams(Map.of("maxDepth", 3));

        ProxyConfig.DslRuleConfig aggDepthRule = new ProxyConfig.DslRuleConfig();
        aggDepthRule.setId("max-agg-depth");
        aggDepthRule.setParams(Map.of("maxDepth", 3));

        cfg.setRules(List.of(queryDepthRule, aggDepthRule));

        DslRuleEngine engine = new DslRuleEngine(cfg);
        List<DslRule> active = engine.selectActiveRules("es8", List.of("orders-2026"), "app1");

        // 3 levels of bool nesting -> allowed
        String threeLevelBool = """
                {"query":{"bool":{"must":[{"bool":{"should":[{"bool":{"filter":{"term":{"a":1}}}}]}}]}}}
                """;
        assertFalse(eval(engine, active, threeLevelBool).blocked());

        // 4 levels of bool/nested nesting -> blocked
        String fourLevelBool = """
                {"query":{"bool":{"must":[{"bool":{"should":[{"bool":{"must":[{"nested":{"path":"items","query":{"term":{"items.id":1}}}}]}}]}}]}}}
                """;
        DslEvaluationResult deepQuery = eval(engine, active, fourLevelBool);
        assertTrue(deepQuery.blocked());
        assertEquals("max-query-depth", deepQuery.blockedRuleId());

        // 4 levels of sub-aggregations -> blocked
        String fourLevelAgg = """
                {"size":0,"aggs":{"a1":{"terms":{"field":"f1"},"aggs":{"a2":{"terms":{"field":"f2"},"aggs":{"a3":{"terms":{"field":"f3"},"aggs":{"a4":{"terms":{"field":"f4"}}}}}}}}}}
                """;
        DslEvaluationResult deepAgg = eval(engine, active, fourLevelAgg);
        assertTrue(deepAgg.blocked());
        assertEquals("max-agg-depth", deepAgg.blockedRuleId());
    }

    @Test
    void shouldSupportWarnModeAccountExemptionIndexScopeAndCustomForbiddenField() {
        ProxyConfig.GuardConfig cfg = new ProxyConfig.GuardConfig();

        // Override no-script to WARN and exempt bi-analyst
        ProxyConfig.DslRuleConfig scriptOverride = new ProxyConfig.DslRuleConfig();
        scriptOverride.setId("no-script");
        scriptOverride.setAction("WARN");
        scriptOverride.setExemptAccounts(List.of("bi-analyst"));

        // Add strict size rule scoped only to orders-*
        ProxyConfig.DslRuleConfig strictOrders = new ProxyConfig.DslRuleConfig();
        strictOrders.setId("strict-orders-size");
        strictOrders.setType("MAX_SIZE");
        strictOrders.setAction("BLOCK");
        strictOrders.setIndices(List.of("orders-*"));
        strictOrders.setParams(Map.of("maxSize", 50));

        // Add custom FORBIDDEN_FIELD rule
        ProxyConfig.DslRuleConfig forbidField = new ProxyConfig.DslRuleConfig();
        forbidField.setId("forbid-significant-terms");
        forbidField.setType("FORBIDDEN_FIELD");
        forbidField.setAction("BLOCK");
        forbidField.setParams(Map.of("fields", List.of("significant_terms")));

        cfg.setRules(List.of(scriptOverride, strictOrders, forbidField));
        DslRuleEngine engine = new DslRuleEngine(cfg);

        // 1. Normal user hitting WARN rule -> allowed with warning
        List<DslRule> appRules = engine.selectActiveRules("es8", List.of("orders-2026"), "app-user");
        DslEvaluationResult warnRes = eval(engine, appRules, "{\"query\":{\"script\":{\"script\":\"true\"}}}");
        assertFalse(warnRes.blocked());
        assertEquals(1, warnRes.warnings().size());
        assertTrue(warnRes.warnings().get(0).contains("no-script"));

        // 2. Exempt bi-analyst -> allowed with ZERO warnings
        List<DslRule> biRules = engine.selectActiveRules("es8", List.of("orders-2026"), "bi-analyst");
        DslEvaluationResult exemptRes = eval(engine, biRules, "{\"query\":{\"script\":{\"script\":\"true\"}}}");
        assertFalse(exemptRes.blocked());
        assertTrue(exemptRes.warnings().isEmpty());

        // 3. Index-scoped rule blocks size=100 on orders-2026, but allows size=100 on logs-2026
        DslEvaluationResult blockedOrder = eval(engine, appRules, "{\"size\":100}");
        assertTrue(blockedOrder.blocked());
        assertEquals("strict-orders-size", blockedOrder.blockedRuleId());

        List<DslRule> logRules = engine.selectActiveRules("es8", List.of("logs-2026"), "app-user");
        assertFalse(eval(engine, logRules, "{\"size\":100}").blocked());

        // 4. Custom FORBIDDEN_FIELD blocks significant_terms
        DslEvaluationResult forbiddenRes = eval(engine, logRules, "{\"aggs\":{\"sig\":{\"significant_terms\":{\"field\":\"tag\"}}}}");
        assertTrue(forbiddenRes.blocked());
        assertEquals("forbid-significant-terms", forbiddenRes.blockedRuleId());
    }

    private static DslEvaluationResult eval(DslRuleEngine engine, List<DslRule> activeRules, String json) {
        ByteBuf buf = Unpooled.copiedBuffer(json, StandardCharsets.UTF_8);
        try {
            return engine.evaluateBody(buf, null, activeRules);
        } finally {
            buf.release();
        }
    }
}
