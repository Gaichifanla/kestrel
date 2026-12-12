package io.github.kestrel.filter.builtin;

import io.github.kestrel.config.ProxyConfig;
import io.github.kestrel.core.auth.AccountPrincipal;
import io.github.kestrel.core.context.ProxyContext;
import io.github.kestrel.filter.FilterChain;
import io.github.kestrel.filter.ProxyFilter;
import io.github.kestrel.protocol.RequestDescriptor;
import io.github.kestrel.protocol.RestAction;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpResponseStatus;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Authenticates requests using standard HTTP Basic Auth (case-insensitive scheme per RFC 7617)
 * and enforces fail-closed account-level action and index ACLs.
 */
public class BasicAuthFilter implements ProxyFilter {

    private record AccountRecord(AccountPrincipal principal, byte[] passwordBytes) {
    }

    private final boolean enabled;
    private final Map<String, AccountRecord> accounts;

    public BasicAuthFilter(ProxyConfig.AuthConfig authConfig) {
        this.enabled = authConfig != null && authConfig.isEnabled();
        Map<String, AccountRecord> map = new HashMap<>();
        if (authConfig != null && authConfig.getAccounts() != null) {
            for (Map.Entry<String, ProxyConfig.AccountConfig> entry : authConfig.getAccounts().entrySet()) {
                String username = entry.getKey();
                ProxyConfig.AccountConfig cfg = entry.getValue();
                List<String> indices = cfg.getAllowedIndices() != null ? List.copyOf(cfg.getAllowedIndices()) : List.of();
                AccountPrincipal principal = new AccountPrincipal(username, cfg.getCluster(), indices, cfg.isAllowWrite(), cfg.isAllowAdmin(), cfg.isAllowMonitor());
                byte[] pwdBytes = (cfg.getPassword() != null ? cfg.getPassword() : "").getBytes(StandardCharsets.UTF_8);
                map.put(username, new AccountRecord(principal, pwdBytes));
            }
        }
        this.accounts = Collections.unmodifiableMap(map);
    }

    @Override
    public String name() {
        return "basic-auth";
    }

    @Override
    public int order() {
        return 10;
    }

    @Override
    public void onRequest(ProxyContext ctx, FilterChain chain) {
        if (!enabled) {
            chain.next(ctx);
            return;
        }

        AccountPrincipal principal = authenticate(ctx);
        if (principal == null) {
            return;
        }

        RequestDescriptor descriptor = ctx.getDescriptor();
        RestAction action = descriptor.action();

        if (!principal.canPerform(action)) {
            ctx.reject(HttpResponseStatus.FORBIDDEN, "Account '" + principal.username() + "' is not allowed to perform " + action);
            return;
        }

        // Enforce index ACLs:
        // - If indices are present in the URI, every index must be authorized.
        // - If a data operation has NO URI index (e.g. GET /_search, POST /_msearch, POST /_mget, POST /_sql, POST /_reindex),
        //   require wildcard ("*") index permission—except global /_bulk which is inspected per-item by BulkGuardFilter.
        if (descriptor.hasIndices()) {
            for (String index : descriptor.indices()) {
                if (!principal.canAccessIndex(index)) {
                    ctx.reject(HttpResponseStatus.FORBIDDEN, "Account '" + principal.username() + "' has no permission on index '" + index + "'");
                    return;
                }
            }
        } else if (requiresGlobalIndexScope(action) && !principal.canAccessAllIndices()) {
            ctx.reject(HttpResponseStatus.FORBIDDEN, "Account '" + principal.username() + "' cannot execute index-less " + action + " on '" + descriptor.rawPath() + "'");
            return;
        }

        ctx.setPrincipal(principal);
        ctx.setTargetCluster(principal.cluster());
        chain.next(ctx);
    }

    public AccountPrincipal authenticateHeader(String authHeader) {
        if (authHeader == null || authHeader.length() <= 6 || !authHeader.regionMatches(true, 0, "Basic ", 0, 6)) {
            return null;
        }
        String decoded;
        try {
            byte[] decodedBytes = Base64.getDecoder().decode(authHeader.substring(6).trim());
            decoded = new String(decodedBytes, StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            return null;
        }

        int sep = decoded.indexOf(':');
        if (sep <= 0) {
            return null;
        }
        String username = decoded.substring(0, sep);
        byte[] providedPwd = decoded.substring(sep + 1).getBytes(StandardCharsets.UTF_8);
        AccountRecord record = accounts.get(username);
        if (record == null || !MessageDigest.isEqual(record.passwordBytes(), providedPwd)) {
            return null;
        }
        return record.principal();
    }

    private AccountPrincipal authenticate(ProxyContext ctx) {
        String authHeader = ctx.getRequest().headers().get(HttpHeaderNames.AUTHORIZATION);
        if (authHeader == null || authHeader.length() <= 6 || !authHeader.regionMatches(true, 0, "Basic ", 0, 6)) {
            ctx.reject(HttpResponseStatus.UNAUTHORIZED, "Missing or invalid Basic Authorization header");
            return null;
        }
        AccountPrincipal principal = authenticateHeader(authHeader);
        if (principal == null) {
            ctx.reject(HttpResponseStatus.UNAUTHORIZED, "Invalid username or password");
            return null;
        }
        return principal;
    }

    private static boolean requiresGlobalIndexScope(RestAction action) {
        return action == RestAction.SEARCH
                || action == RestAction.GET_DOC
                || action == RestAction.INDEX_DOC
                || action == RestAction.DELETE_DOC
                || action == RestAction.INDEX_READ
                || action == RestAction.INDEX_WRITE;
    }
}
