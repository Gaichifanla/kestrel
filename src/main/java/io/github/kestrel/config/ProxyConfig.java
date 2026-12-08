package io.github.kestrel.config;

import java.util.ArrayList;
import java.util.List;

public class ProxyConfig {

    private ServerConfig server = new ServerConfig();
    private BackendConfig backend = new BackendConfig();

    public ServerConfig getServer() {
        return server;
    }

    public void setServer(ServerConfig server) {
        this.server = server;
    }

    public BackendConfig getBackend() {
        return backend;
    }

    public void setBackend(BackendConfig backend) {
        this.backend = backend;
    }

    public static class ServerConfig {
        private String host = "0.0.0.0";
        private int port = 19200;
        private int bossThreads = 1;
        private int workerThreads = 0;

        public String getHost() {
            return host;
        }

        public void setHost(String host) {
            this.host = host;
        }

        public int getPort() {
            return port;
        }

        public void setPort(int port) {
            this.port = port;
        }

        public int getBossThreads() {
            return bossThreads;
        }

        public void setBossThreads(int bossThreads) {
            this.bossThreads = bossThreads;
        }

        public int getWorkerThreads() {
            return workerThreads;
        }

        public void setWorkerThreads(int workerThreads) {
            this.workerThreads = workerThreads;
        }
    }

    public static class BackendConfig {
        private List<NodeConfig> nodes = new ArrayList<>();
        private int connectTimeoutMs = 3000;
        private int maxConnectionsPerNodePerEventLoop = 16;
        private int maxPendingAcquires = 1024;

        public List<NodeConfig> getNodes() {
            return nodes;
        }

        public void setNodes(List<NodeConfig> nodes) {
            this.nodes = nodes;
        }

        public int getConnectTimeoutMs() {
            return connectTimeoutMs;
        }

        public void setConnectTimeoutMs(int connectTimeoutMs) {
            this.connectTimeoutMs = connectTimeoutMs;
        }

        public int getMaxConnectionsPerNodePerEventLoop() {
            return maxConnectionsPerNodePerEventLoop;
        }

        public void setMaxConnectionsPerNodePerEventLoop(int maxConnectionsPerNodePerEventLoop) {
            this.maxConnectionsPerNodePerEventLoop = maxConnectionsPerNodePerEventLoop;
        }

        public int getMaxPendingAcquires() {
            return maxPendingAcquires;
        }

        public void setMaxPendingAcquires(int maxPendingAcquires) {
            this.maxPendingAcquires = maxPendingAcquires;
        }
    }

    public static class NodeConfig {
        private String host;
        private int port = 9200;

        public NodeConfig() {
        }

        public NodeConfig(String host, int port) {
            this.host = host;
            this.port = port;
        }

        public String getHost() {
            return host;
        }

        public void setHost(String host) {
            this.host = host;
        }

        public int getPort() {
            return port;
        }

        public void setPort(int port) {
            this.port = port;
        }
    }
}
