package io.github.kestrel.protocol.dsl;

/**
 * Action taken when a DSL guard rule is triggered.
 */
public enum RuleAction {

    /** 直接拦截请求并返回 HTTP 403 */
    BLOCK,
    /** 仅记录告警日志并放行请求（用于新规则灰度观察） */
    WARN
}
