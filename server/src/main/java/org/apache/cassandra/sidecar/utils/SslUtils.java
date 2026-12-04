/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.sidecar.utils;

import java.io.FileInputStream;
import java.io.IOException;
import java.security.KeyStore;
import java.security.KeyStoreException;
import java.security.NoSuchAlgorithmException;
import java.security.NoSuchProviderException;
import java.security.Provider;
import java.security.cert.CertificateException;
import java.util.Objects;
import java.util.function.Function;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.X509KeyManager;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.vertx.core.Vertx;
import io.vertx.core.net.JksOptions;
import io.vertx.core.net.KeyCertOptions;
import io.vertx.core.net.KeyStoreOptions;
import io.vertx.core.net.KeyStoreOptionsBase;
import io.vertx.core.net.PfxOptions;
import io.vertx.core.net.SSLEngineOptions;
import io.vertx.core.net.SSLOptions;
import io.vertx.core.net.TCPSSLOptions;
import io.vertx.core.net.TrustOptions;
import org.apache.cassandra.sidecar.config.KeyStoreConfiguration;
import org.apache.cassandra.sidecar.tls.ProviderKeyCertOptions;
import org.apache.cassandra.sidecar.tls.ProviderTrustOptions;
import org.apache.cassandra.sidecar.tls.SecurityProviders;
import org.apache.cassandra.sidecar.tls.TlsEngineSettings;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.VisibleForTesting;

/**
 * Utility class for SSL related operations
 */
public class SslUtils
{
    private static final Logger LOGGER = LoggerFactory.getLogger(SslUtils.class);

    /**
     * Given the parameters, validate the keystore can be loaded and is usable
     *
     * @param config the keystore configuration
     * @throws KeyStoreException        when there is an error accessing the keystore
     * @throws NoSuchAlgorithmException when the keystore type algorithm is not available
     * @throws IOException              when an IO exception occurs
     * @throws CertificateException     when a problem was encountered with the certificate
     */
    public static void validateSslOpts(KeyStoreConfiguration config) throws KeyStoreException,
                                                                            NoSuchAlgorithmException,
                                                                            IOException,
                                                                            CertificateException
    {
        loadKeyStore(config);
    }

    /**
     * Loads the key store or trust store described by {@code config}. The provider needed by the store is
     * registered first (see {@link SecurityProviders#ensureInstalledFor(KeyStoreConfiguration)}).
     *
     * @param config the key store or trust store configuration
     * @return the loaded store
     * @throws KeyStoreException        when there is an error accessing the store
     * @throws NoSuchAlgorithmException when the store type algorithm is not available
     * @throws IOException              when an IO exception occurs
     * @throws CertificateException     when a problem was encountered with the certificate
     */
    public static KeyStore loadKeyStore(KeyStoreConfiguration config) throws KeyStoreException,
                                                                             NoSuchAlgorithmException,
                                                                             IOException,
                                                                             CertificateException
    {
        Objects.requireNonNull(config, "config must be provided");
        SecurityProviders.ensureInstalledFor(config);

        KeyStore ks;

        if (config.type() != null)
            ks = keyStoreInstance(config.type(), config.provider());
        else if (config.path().endsWith("p12"))
            ks = keyStoreInstance("PKCS12", config.provider());
        else if (config.path().endsWith("jks"))
            ks = keyStoreInstance("JKS", config.provider());
        else
            throw new IllegalArgumentException("Unrecognized keystore format extension: "
                                               + config.path().substring(config.path().length() - 3));
        try (FileInputStream keystore = new FileInputStream(config.path()))
        {
            ks.load(keystore, config.password().toCharArray());
        }
        return ks;
    }

    /**
     * Configures the TLS engine of the server or client options, and logs the resulting engine.
     *
     * @param options  the server or client options
     * @param settings the TLS engine settings
     * @param target   a description of the options being configured, used for logging, or {@code null}
     */
    public static void configureEngine(TCPSSLOptions options, TlsEngineSettings settings, @Nullable String target)
    {
        SSLEngineOptions engineOptions = settings.vertxEngineOptions();
        if (engineOptions != null)
        {
            options.setSslEngineOptions(engineOptions);
        }

        Provider jsseProvider = settings.jsseProvider();
        // Keeps the log messages that predate the post-quantum options unchanged
        String suffix = target != null ? " in " + target : "";
        if (settings.engine() == TlsEngineSettings.Engine.OPENSSL)
        {
            LOGGER.info("Using OpenSSL for encryption{}", suffix);
        }
        else if (jsseProvider != null)
        {
            LOGGER.info("Using JSSE provider {} for encryption{}", jsseProvider.getName(), suffix);
        }
        else
        {
            LOGGER.warn("OpenSSL not enabled, using JDK for TLS{}", suffix);
        }

        if (!settings.isDefault())
        {
            LOGGER.info("TLS engine settings{}: {}", suffix, settings);
        }
    }

    public static void setKeyStoreConfiguration(SSLOptions options, KeyStoreConfiguration keystore, long timestamp)
    {
        setKeyStoreConfiguration(options, keystore, null, timestamp);
    }

    /**
     * Configures the key store of the {@link SSLOptions}. When the TLS engine uses a JSSE provider, the key
     * managers are created from that provider.
     *
     * @param options   the SSL options
     * @param keystore  the key store configuration
     * @param settings  the TLS engine settings, or {@code null} for the JVM defaults
     * @param timestamp a timestamp for the keystore file for when the file was last changed, or 0 for the
     *                  startup value
     */
    public static void setKeyStoreConfiguration(SSLOptions options,
                                                KeyStoreConfiguration keystore,
                                                @Nullable TlsEngineSettings settings,
                                                long timestamp)
    {
        KeyStoreOptionsBase storeOptions = storeOptions(keystore, "KeyStore");
        KeyCertOptions keyCertOptions = usesJsseProvider(settings)
                                        ? new ProviderKeyCertOptions(storeOptions, settings)
                                        : storeOptions;
        options.setKeyCertOptions(new WrappedKeyCertOptions(timestamp, keyCertOptions));
    }

    public static void setTrustStoreConfiguration(SSLOptions options, KeyStoreConfiguration truststore)
    {
        setTrustStoreConfiguration(options, truststore, null);
    }

    /**
     * Configures the trust store of the {@link SSLOptions}. When the TLS engine uses a JSSE provider, the trust
     * managers are created from that provider.
     *
     * @param options    the SSL options
     * @param truststore the trust store configuration
     * @param settings   the TLS engine settings, or {@code null} for the JVM defaults
     */
    public static void setTrustStoreConfiguration(SSLOptions options,
                                                  KeyStoreConfiguration truststore,
                                                  @Nullable TlsEngineSettings settings)
    {
        KeyStoreOptionsBase storeOptions = storeOptions(truststore, "TrustStore");
        TrustOptions trustOptions = usesJsseProvider(settings)
                                    ? new ProviderTrustOptions(storeOptions, settings)
                                    : storeOptions;
        options.setTrustOptions(trustOptions);
    }

    /**
     * Returns the Vert.x options that load the store. JKS and PKCS12 stores without an explicit provider keep
     * using {@link JksOptions} and {@link PfxOptions}; any other store type, or a store with an explicit
     * provider, uses the generic {@link KeyStoreOptions}.
     */
    private static KeyStoreOptionsBase storeOptions(KeyStoreConfiguration config, String storeName)
    {
        SecurityProviders.ensureInstalledFor(config);
        String type = config.type();
        if (config.provider() == null && "JKS".equals(type))
        {
            return new JksOptions().setPath(config.path()).setPassword(config.password());
        }
        if (config.provider() == null && "PKCS12".equals(type))
        {
            return new PfxOptions().setPath(config.path()).setPassword(config.password());
        }
        if (type == null || type.trim().isEmpty())
        {
            throw new UnsupportedOperationException(storeName + " with type " + type + " is not supported");
        }
        return new KeyStoreOptions().setType(type)
                                    .setProvider(config.provider())
                                    .setPath(config.path())
                                    .setPassword(config.password());
    }

    private static boolean usesJsseProvider(@Nullable TlsEngineSettings settings)
    {
        return settings != null && settings.jsseProvider() != null;
    }

    private static KeyStore keyStoreInstance(String type, @Nullable String provider) throws KeyStoreException
    {
        if (provider == null)
        {
            return KeyStore.getInstance(type);
        }
        try
        {
            return KeyStore.getInstance(type, provider);
        }
        catch (NoSuchProviderException e)
        {
            throw new KeyStoreException("Security provider " + provider + " is not installed", e);
        }
    }

    /**
     * Vertx makes a determination on whether the SSL context should be reloaded based on whether the
     * {@link SSLOptions} have changed. This means that if the keystore certificate file changed but the file
     * name remains the same, the SSL context is not considered to have been changed.
     *
     * <p>This class allows for us to keep track of the last modified timestamp of the underlying file, and if
     * the underlying file changes, we propagate that information to the {@link SSLOptions} via the equality method in
     * this class. When the old timestamp and new timestamp differ, we'll force the SSL context reloading in vertx.
     */
    static class WrappedKeyCertOptions implements KeyCertOptions
    {
        private final long timestamp;
        private final KeyCertOptions delegate;

        WrappedKeyCertOptions(long timestamp, KeyCertOptions delegate)
        {
            this.timestamp = timestamp;
            this.delegate = delegate;
        }

        @Override
        public KeyCertOptions copy()
        {
            return new WrappedKeyCertOptions(timestamp, delegate.copy());
        }

        /**
         * @return the wrapped key cert options
         */
        @VisibleForTesting
        KeyCertOptions delegate()
        {
            return delegate;
        }

        @Override
        public KeyManagerFactory getKeyManagerFactory(Vertx vertx) throws Exception
        {
            return delegate.getKeyManagerFactory(vertx);
        }

        @Override
        public Function<String, X509KeyManager> keyManagerMapper(Vertx vertx) throws Exception
        {
            return delegate.keyManagerMapper(vertx);
        }

        @Override
        public Function<String, KeyManagerFactory> keyManagerFactoryMapper(Vertx vertx) throws Exception
        {
            return delegate.keyManagerFactoryMapper(vertx);
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            WrappedKeyCertOptions that = (WrappedKeyCertOptions) o;
            return timestamp == that.timestamp
                   && Objects.equals(delegate, that.delegate);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(timestamp, delegate);
        }
    }
}
