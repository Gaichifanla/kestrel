package io.github.kestrel.config;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConfigLoaderValidationTest {

    @Test
    void shouldFailFastOnUnknownClusterReference(@TempDir Path tempDir) throws Exception {
        Path cfgFile = tempDir.resolve("bad-cluster.yaml");
        Files.writeString(cfgFile, """
                server:
                  port: 19200
                clusters:
                  es8:
                    nodes:
                      - host: "127.0.0.1"
                        port: 9200
                auth:
                  enabled: true
                  accounts:
                    alice:
                      password: "secret"
                      cluster: "nonexistent"
                """);
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> ConfigLoader.loadFromFile(cfgFile));
        assertTrue(ex.getMessage().contains("nonexistent"));
    }

    @Test
    void shouldFailFastOnEmptyAccountPassword(@TempDir Path tempDir) throws Exception {
        Path cfgFile = tempDir.resolve("empty-pwd.yaml");
        Files.writeString(cfgFile, """
                server:
                  port: 19200
                clusters:
                  es8:
                    nodes:
                      - host: "127.0.0.1"
                        port: 9200
                auth:
                  enabled: true
                  accounts:
                    alice:
                      password: ""
                      cluster: "es8"
                """);
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> ConfigLoader.loadFromFile(cfgFile));
        assertTrue(ex.getMessage().contains("password"));
    }

    @Test
    void shouldRejectDuplicateAccountNamesInYaml(@TempDir Path tempDir) throws Exception {
        Path cfgFile = tempDir.resolve("dup-account.yaml");
        Files.writeString(cfgFile, """
                server:
                  port: 19200
                clusters:
                  es8:
                    nodes:
                      - host: "127.0.0.1"
                        port: 9200
                auth:
                  enabled: true
                  accounts:
                    alice:
                      password: "p1"
                      cluster: "es8"
                    alice:
                      password: "p2"
                      cluster: "es8"
                """);
        IllegalStateException ex = assertThrows(IllegalStateException.class, () -> ConfigLoader.loadFromFile(cfgFile));
        assertTrue(ex.getCause() != null && ex.getCause().getMessage().contains("Duplicate field 'alice'"));
    }
}
