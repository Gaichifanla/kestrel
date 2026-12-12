package io.github.kestrel.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

public final class ConfigLoader {

    private static final String DEFAULT_CONFIG_RESOURCE = "kestrel.yaml";
    private static final ObjectMapper YAML_MAPPER = new ObjectMapper(new YAMLFactory());

    private ConfigLoader() {
    }

    public static ProxyConfig load() {
        String externalPath = System.getProperty("config");
        if (externalPath != null && !externalPath.isBlank()) {
            return loadFromFile(Path.of(externalPath));
        }
        return loadFromClasspath(DEFAULT_CONFIG_RESOURCE);
    }

    public static ProxyConfig loadFromFile(Path path) {
        try (InputStream in = Files.newInputStream(path)) {
            return validate(YAML_MAPPER.readValue(in, ProxyConfig.class));
        } catch (IOException e) {
            throw new IllegalStateException("Failed to load config from file: " + path, e);
        }
    }

    public static ProxyConfig loadFromClasspath(String resourceName) {
        try (InputStream in = ConfigLoader.class.getClassLoader().getResourceAsStream(resourceName)) {
            if (in == null) {
                throw new IllegalStateException("Config resource not found on classpath: " + resourceName);
            }
            return validate(YAML_MAPPER.readValue(in, ProxyConfig.class));
        } catch (IOException e) {
            throw new IllegalStateException("Failed to load config from classpath: " + resourceName, e);
        }
    }

    private static ProxyConfig validate(ProxyConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("ProxyConfig must not be null.");
        }
        int port = config.getServer().getPort();
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("Invalid server.port: " + port);
        }
        boolean hasClusters = config.getClusters() != null && !config.getClusters().isEmpty();
        boolean hasLegacyNodes = config.getBackend() != null && !config.getBackend().getNodes().isEmpty();
        if (!hasClusters && !hasLegacyNodes) {
            throw new IllegalArgumentException("At least one Elasticsearch cluster or backend node must be configured.");
        }
        if (hasClusters) {
            for (Map.Entry<String, ProxyConfig.ClusterConfig> entry : config.getClusters().entrySet()) {
                ProxyConfig.ClusterConfig c = entry.getValue();
                if (c == null || c.getNodes() == null || c.getNodes().isEmpty()) {
                    throw new IllegalArgumentException("Cluster '" + entry.getKey() + "' must define at least one node.");
                }
                for (ProxyConfig.NodeConfig node : c.getNodes()) {
                    if (node.getHost() == null || node.getHost().isBlank() || node.getPort() <= 0 || node.getPort() > 65535) {
                        throw new IllegalArgumentException("Invalid node in cluster '" + entry.getKey() + "': " + node.getHost() + ":" + node.getPort());
                    }
                }
            }
        }
        if (config.getAuth() != null && config.getAuth().isEnabled()) {
            if (config.getAuth().getAccounts() == null || config.getAuth().getAccounts().isEmpty()) {
                throw new IllegalArgumentException("auth.enabled is true but no accounts are configured.");
            }
            for (Map.Entry<String, ProxyConfig.AccountConfig> entry : config.getAuth().getAccounts().entrySet()) {
                String user = entry.getKey();
                ProxyConfig.AccountConfig acc = entry.getValue();
                if (acc == null || acc.getPassword() == null || acc.getPassword().isEmpty()) {
                    throw new IllegalArgumentException("Account '" + user + "' must have a non-empty password.");
                }
                if (hasClusters && (acc.getCluster() == null || !config.getClusters().containsKey(acc.getCluster()))) {
                    throw new IllegalArgumentException("Account '" + user + "' references unknown cluster '" + acc.getCluster() + "'.");
                }
            }
        }
        return config;
    }
}
