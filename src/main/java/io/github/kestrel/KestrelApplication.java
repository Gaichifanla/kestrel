package io.github.kestrel;

import io.github.kestrel.config.ConfigLoader;
import io.github.kestrel.config.ProxyConfig;
import io.github.kestrel.core.server.ProxyServer;
import io.github.kestrel.filter.FilterLoader;
import io.github.kestrel.filter.ProxyFilter;

import java.util.List;

public class KestrelApplication {

    public static void main(String[] args) throws InterruptedException {
        ProxyConfig config = ConfigLoader.load();
        List<ProxyFilter> filters = FilterLoader.loadAll();

        ProxyServer server = new ProxyServer(config, filters);
        Runtime.getRuntime().addShutdownHook(new Thread(server::shutdown, "kestrel-shutdown"));

        server.start();
        server.blockUntilShutdown();
    }
}
