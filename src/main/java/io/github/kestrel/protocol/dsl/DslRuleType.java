package io.github.kestrel.protocol.dsl;

/**
 * Built-in Elasticsearch _search DSL protection rule types.
 */
public enum DslRuleType {

    /** 限制顶层 size 返回条数上限 */
    MAX_SIZE,
    /** 限制深分页 from + size 上限 */
    MAX_FROM_PLUS_SIZE,
    /** 禁止 wildcard 查询中的左模糊（*abc / ?abc） */
    NO_LEADING_WILDCARD,
    /** 禁止 script / script_fields / script_score 脚本查询 */
    NO_SCRIPT,
    /** 禁止 regexp 正则查询 */
    NO_REGEXP,
    /** 限制 aggs / aggregations 中桶（如 terms / top_hits）的 size 上限 */
    MAX_AGG_SIZE,
    /** 限制 bool / nested / has_child / has_parent 查询逻辑嵌套层数 */
    MAX_QUERY_DEPTH,
    /** 限制 aggs / aggregations 子聚合嵌套层数 */
    MAX_AGG_DEPTH,
    /** 通用扩展：禁止出现指定 DSL 关键字列表 */
    FORBIDDEN_FIELD
}
