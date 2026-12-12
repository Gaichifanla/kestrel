package io.github.kestrel.core.cluster;

import io.github.kestrel.config.ProxyConfig;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.File;
import java.io.FileInputStream;
import java.io.InputStream;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.Collection;

/**
 * Builds Netty SslContext (for proxy forwarding) and JDK SSLContext (for health probes)
 * from a cluster's TLS configuration.
 */
public final class SslContextFactory {

    private SslContextFactory() {
    }

    public static SslContext buildNettyClientContext(ProxyConfig.TlsConfig tls) {
        if (tls == null || !tls.isEnabled()) {
            return null;
        }
        try {
            SslContextBuilder builder = SslContextBuilder.forClient();
            if (tls.isInsecureSkipVerify()) {
                builder.trustManager(InsecureTrustManagerFactory.INSTANCE);
            } else if (tls.getTrustCertPath() != null && !tls.getTrustCertPath().isBlank()) {
                builder.trustManager(new File(tls.getTrustCertPath()));
            }
            return builder.build();
        } catch (Exception e) {
            throw new IllegalStateException("Failed to build Netty client SslContext", e);
        }
    }

    public static SSLContext buildJdkClientContext(ProxyConfig.TlsConfig tls) {
        if (tls == null || !tls.isEnabled()) {
            return null;
        }
        try {
            SSLContext sslContext = SSLContext.getInstance("TLS");
            if (tls.isInsecureSkipVerify()) {
                sslContext.init(null, InsecureTrustManagerFactory.INSTANCE.getTrustManagers(), new SecureRandom());
                return sslContext;
            }
            if (tls.getTrustCertPath() != null && !tls.getTrustCertPath().isBlank()) {
                KeyStore ks = KeyStore.getInstance(KeyStore.getDefaultType());
                ks.load(null, null);
                CertificateFactory cf = CertificateFactory.getInstance("X.509");
                try (InputStream in = new FileInputStream(tls.getTrustCertPath())) {
                    Collection<? extends Certificate> certs = cf.generateCertificates(in);
                    int i = 0;
                    for (Certificate cert : certs) {
                        ks.setCertificateEntry("ca-" + (i++), cert);
                    }
                }
                TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                tmf.init(ks);
                sslContext.init(null, tmf.getTrustManagers(), new SecureRandom());
                return sslContext;
            }
            return SSLContext.getDefault();
        } catch (Exception e) {
            throw new IllegalStateException("Failed to build JDK SSLContext", e);
        }
    }
}
