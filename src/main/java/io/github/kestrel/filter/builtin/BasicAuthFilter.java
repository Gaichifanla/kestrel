package io.github.kestrel.filter.builtin;

import io.github.kestrel.config.ProxyConfig;
import io.github.kestrel.core.auth.AccountPrincipal;
import io.github.kestrel.core.context.ProxyContext;
import io.github.kestrel.filter.FilterChain;
import io.github.kestrel.filter.ProxyFilter;
import io.github.kestrel.protocol.RequestDescriptor;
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
 * Authenticates requests using standard HTTP Basic Auth and enforces account-level action and index permissions.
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
            for (var entry : authConfig.getAccounts().entrySet()) {
                String username = entry.getKey();
                ProxyConfig.AccountConfig cfg = entry.getValue();
                List<String> indices = cfg.getAllowedIndices() != null ? List.copyOf(cfg.getAllowedIndices()) : List.of();
                AccountPrincipal principal = new AccountPrincipal(username, cfg.getCluster(), indices, cfg.isAllowWrite(), cfg.isAllowAdmin());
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

        String authHeader = ctx.getRequest().headers().get(HttpHeaderNames.AUTHORIZATION);
        if (authHeader == null || !authHeader.startsWith("Basic ")) {
            ctx.reject(HttpResponseStatus.UNAUTHORIZED, "Missing or invalid Basic Authorization header");
            return;
        }

        String decoded;
        try {
            byte[] decodedBytes = Base64.getDecoder().decode(authHeader.substring(6).trim());
            decoded = new String(decodedBytes, StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            ctx.reject(HttpResponseStatus.UNAUTHORIZED, "Malformed Basic Authorization header");
            return;
        }

        int sep = decoded.indexOf(':');
        if (sep <= 0) {
            ctx.reject(HttpResponseStatus.UNAUTHORIZED, "Invalid Basic credentials format");
            return;
        }

        String username = decoded.substring(0, sep);
        byte[] providedPwd = decoded.substring(sep + 1).getBytes(StandardCharsets.UTF_8);
        AccountRecord record = accounts.get(username);
        if (record == null || !MessageDigest.isEqual(record.passwordBytes(), providedPwd)) {
            ctx.reject(HttpResponseStatus.UNAUTHORIZED, "Invalid username or password");
            return;
        }

        AccountPrincipal principal = record.principal();
        RequestDescriptor descriptor = ctx.getDescriptor();

        if (!principal.canPerform(descriptor.action())) {
            ctx.reject(HttpResponseStatus.FORBIDDEN, "Account '" + username + "' is not allowed to perform " + descriptor.action());
            return;
        }

        if (descriptor.hasIndices()) {
            for (String index : descriptor.indices()) {
                if (!principal.canAccessIndex(index)) {
                    ctx.reject(HttpResponseStatus.FORBIDDEN, "Account '" + username + "' has no permission on index '" + index + "'");
                    return;
                }
            }
        }

        ctx.setPrincipal(principal);
        ctx.setTargetCluster(principal.cluster());
        chain.next(ctx);
    }
}
