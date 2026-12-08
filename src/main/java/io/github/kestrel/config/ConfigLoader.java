package io.github.kestrel.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;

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
        boolean hasClusters = config.getClusters() != null && !config.getClusters().isEmpty();
        boolean hasLegacyNodes = config.getBackend() != null && !config.getBackend().getNodes().isEmpty();
        if (!hasClusters && !hasLegacyNodes) {
            throw new IllegalArgumentException("At least one Elasticsearch cluster or backend node must be configured.");
        }
        return config;
    }
}
