package io.github.kestrel.filter;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.ServiceLoader;

public final class FilterLoader {

    private static final Logger log = LoggerFactory.getLogger(FilterLoader.class);

    private FilterLoader() {
    }

    public static List<ProxyFilter> loadAll() {
        List<ProxyFilter> filters = new ArrayList<>();
        ServiceLoader<ProxyFilter> loader = ServiceLoader.load(ProxyFilter.class);
        for (ProxyFilter filter : loader) {
            filters.add(filter);
        }
        filters.sort(Comparator.comparingInt(ProxyFilter::order));
        for (ProxyFilter f : filters) {
            log.info("Loaded ProxyFilter via SPI: name={}, order={}", f.name(), f.order());
        }
        return List.copyOf(filters);
    }
}
