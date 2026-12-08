package io.github.kestrel.core.context;

import io.github.kestrel.protocol.RequestDescriptor;
import io.github.kestrel.protocol.RequestClassifier;
import io.netty.channel.Channel;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Carries per-request metadata across the filter chain and proxy forwarding lifecycle.
 */
public class ProxyContext {

    private static final AtomicLong REQUEST_ID_GEN = new AtomicLong(1);

    private final long requestId;
    private final Channel inboundChannel;
    private final HttpRequest request;
    private final RequestDescriptor descriptor;
    private final long startTimeNanos;
    private final Map<String, Object> attributes = new HashMap<>(4);

    private BackendNode targetNode;
    private boolean shortCircuited;
    private HttpResponseStatus rejectStatus;
    private String rejectMessage;

    public ProxyContext(Channel inboundChannel, HttpRequest request) {
        this.requestId = REQUEST_ID_GEN.getAndIncrement();
        this.inboundChannel = inboundChannel;
        this.request = request;
        this.descriptor = RequestClassifier.classify(request.method(), request.uri());
        this.startTimeNanos = System.nanoTime();
    }

    public long getRequestId() {
        return requestId;
    }

    public Channel getInboundChannel() {
        return inboundChannel;
    }

    public HttpRequest getRequest() {
        return request;
    }

    public RequestDescriptor getRequestDescriptor() {
        return descriptor;
    }

    public long getStartTimeNanos() {
        return startTimeNanos;
    }

    public double elapsedMillis() {
        return (System.nanoTime() - startTimeNanos) / 1_000_000.0;
    }

    public BackendNode getTargetNode() {
        return targetNode;
    }

    public void setTargetNode(BackendNode targetNode) {
        this.targetNode = targetNode;
    }

    public void reject(HttpResponseStatus status, String message) {
        this.shortCircuited = true;
        this.rejectStatus = status;
        this.rejectMessage = message;
    }

    public boolean isShortCircuited() {
        return shortCircuited;
    }

    public HttpResponseStatus getRejectStatus() {
        return rejectStatus;
    }

    public String getRejectMessage() {
        return rejectMessage;
    }

    public void putAttribute(String key, Object value) {
        attributes.put(key, value);
    }

    @SuppressWarnings("unchecked")
    public <T> T getAttribute(String key) {
        return (T) attributes.get(key);
    }
}
