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
import java.security.cert.CertificateException;
import java.util.Objects;
import java.util.function.Function;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.X509KeyManager;

import io.vertx.core.Vertx;
import io.vertx.core.net.JksOptions;
import io.vertx.core.net.KeyCertOptions;
import io.vertx.core.net.KeyStoreOptions;
import io.vertx.core.net.KeyStoreOptionsBase;
import io.vertx.core.net.PfxOptions;
import io.vertx.core.net.SSLOptions;
import org.apache.cassandra.sidecar.config.KeyStoreConfiguration;
import org.apache.cassandra.sidecar.tls.SecurityProviders;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.VisibleForTesting;

/**
 * Utility class for SSL related operations
 */
public class SslUtils
{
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

    public static void setKeyStoreConfiguration(SSLOptions options, KeyStoreConfiguration keystore, long timestamp)
    {
        options.setKeyCertOptions(new WrappedKeyCertOptions(timestamp, storeOptions(keystore, "KeyStore")));
    }

    public static void setTrustStoreConfiguration(SSLOptions options, KeyStoreConfiguration truststore)
    {
        options.setTrustOptions(storeOptions(truststore, "TrustStore"));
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
