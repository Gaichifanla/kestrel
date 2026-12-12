package io.github.kestrel.config;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;

public final class ConfigLoader {

    private static final String DEFAULT_CONFIG_RESOURCE = "kestrel.yaml";
    private static final ObjectMapper YAML_MAPPER = new ObjectMapper(new YAMLFactory())
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);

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
            return loadAndValidate(in);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to load config from file: " + path, e);
        }
    }

    public static ProxyConfig loadFromClasspath(String resourceName) {
        try (InputStream in = ConfigLoader.class.getClassLoader().getResourceAsStream(resourceName)) {
            if (in == null) {
                throw new IllegalStateException("Config resource not found on classpath: " + resourceName);
            }
            return loadAndValidate(in);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to load config from classpath: " + resourceName, e);
        }
    }

    private static ProxyConfig loadAndValidate(InputStream in) throws IOException {
        ProxyConfig config = YAML_MAPPER.readValue(in, ProxyConfig.class);
        if (config == null) {
            throw new IllegalArgumentException("ProxyConfig must not be null.");
        }
        config.validate();
        return config;
    }
}
