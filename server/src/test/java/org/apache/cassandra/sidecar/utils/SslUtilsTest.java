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

import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.Security;
import java.util.Collections;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.vertx.core.net.JksOptions;
import io.vertx.core.net.KeyStoreOptions;
import io.vertx.core.net.PfxOptions;
import io.vertx.core.net.SSLOptions;
import org.apache.cassandra.sidecar.common.server.utils.SecondBoundConfiguration;
import org.apache.cassandra.sidecar.config.KeyStoreConfiguration;
import org.apache.cassandra.sidecar.config.yaml.KeyStoreConfigurationImpl;
import org.apache.cassandra.sidecar.config.yaml.SslConfigurationImpl;
import org.apache.cassandra.sidecar.tls.ProviderKeyCertOptions;
import org.apache.cassandra.sidecar.tls.ProviderTrustOptions;
import org.apache.cassandra.sidecar.tls.SecurityProviders;
import org.apache.cassandra.sidecar.tls.TlsEngineSettings;
import org.apache.cassandra.testing.utils.tls.CertificateBuilder;
import org.apache.cassandra.testing.utils.tls.CertificateBundle;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link SslUtils}
 */
class SslUtilsTest
{
    private static final String PASSWORD = "password";

    @TempDir
    static Path stores;

    static Path pqKeyStore;
    static Path dualKeyStore;

    @BeforeAll
    static void createKeyStores() throws Exception
    {
        CertificateBundle ecRoot = new CertificateBuilder().subject("CN=EC CA").isCertificateAuthority(true)
                                                           .ecp256Algorithm().buildSelfSigned();
        CertificateBundle pqRoot = new CertificateBuilder().subject("CN=PQ CA").isCertificateAuthority(true)
                                                           .mlDsa65Algorithm().buildSelfSigned();
        CertificateBundle ec = new CertificateBuilder().subject("CN=localhost").ecp256Algorithm().buildIssuedBy(ecRoot);
        CertificateBundle pq = new CertificateBuilder().subject("CN=localhost").mlDsa65Algorithm().buildIssuedBy(pqRoot);
        pqKeyStore = keyStore("pq", pq);
        dualKeyStore = keyStore("dual", ec, pq);
    }

    @Test
    void bouncyCastleTrustManagersTrustTheCertificatesOfKeyEntries() throws Exception
    {
        // A trust store that is also a key store, as when truststore.path points to the key store. The trust
        // managers must not try to read the private keys, whose password they do not know.
        TlsEngineSettings bouncyCastle = TlsEngineSettings.from(bouncyCastleSsl());
        TrustManagerFactory factory = bouncyCastle.trustManagerFactory(SslUtils.loadKeyStore(store(dualKeyStore)));
        X509TrustManager trustManager = (X509TrustManager) factory.getTrustManagers()[0];
        assertThat(trustManager.getAcceptedIssuers()).hasSize(2);
    }

    @Test
    void storesWithoutProviderKeepTheExistingVertxOptions()
    {
        SSLOptions options = new SSLOptions();
        SslUtils.setKeyStoreConfiguration(options, new KeyStoreConfigurationImpl("ks.jks", PASSWORD, "JKS"), 0);
        SslUtils.setTrustStoreConfiguration(options, new KeyStoreConfigurationImpl("ts.p12", PASSWORD, "PKCS12"));
        assertThat(delegateOf(options)).isExactlyInstanceOf(JksOptions.class);
        assertThat(options.getTrustOptions()).isExactlyInstanceOf(PfxOptions.class);

        // Default engine settings keep the JVM default key and trust managers
        TlsEngineSettings defaults = TlsEngineSettings.from(SslConfigurationImpl.builder().enabled(true).build());
        SslUtils.setKeyStoreConfiguration(options, new KeyStoreConfigurationImpl("ks.p12", PASSWORD, "PKCS12"), defaults, 0);
        SslUtils.setTrustStoreConfiguration(options, new KeyStoreConfigurationImpl("ts.jks", PASSWORD, "JKS"), defaults);
        assertThat(delegateOf(options)).isExactlyInstanceOf(PfxOptions.class);
        assertThat(options.getTrustOptions()).isExactlyInstanceOf(JksOptions.class);
    }

    @Test
    void storesWithProviderUseGenericKeyStoreOptions()
    {
        SSLOptions options = new SSLOptions();
        KeyStoreConfiguration keyStore = new KeyStoreConfigurationImpl("ks.p12", PASSWORD, "PKCS12",
                                                                       SecurityProviders.BOUNCY_CASTLE,
                                                                       SecondBoundConfiguration.ZERO);
        SslUtils.setKeyStoreConfiguration(options, keyStore, 0);
        assertThat(delegateOf(options)).isExactlyInstanceOf(KeyStoreOptions.class);
        KeyStoreOptions keyStoreOptions = (KeyStoreOptions) delegateOf(options);
        assertThat(keyStoreOptions.getType()).isEqualTo("PKCS12");
        assertThat(keyStoreOptions.getProvider()).isEqualTo(SecurityProviders.BOUNCY_CASTLE);
        assertThat(Security.getProvider(SecurityProviders.BOUNCY_CASTLE)).isNotNull();
    }

    @Test
    void jsseProviderWrapsTheStoreOptions()
    {
        TlsEngineSettings bouncyCastle = TlsEngineSettings.from(bouncyCastleSsl());
        SSLOptions options = new SSLOptions();
        SslUtils.setKeyStoreConfiguration(options, store(dualKeyStore), bouncyCastle, 0);
        SslUtils.setTrustStoreConfiguration(options, store(dualKeyStore), bouncyCastle);
        assertThat(delegateOf(options)).isInstanceOf(ProviderKeyCertOptions.class);
        assertThat(options.getTrustOptions()).isInstanceOf(ProviderTrustOptions.class);
    }

    @Test
    void reloadIsDetectedForProviderBackedKeyStores()
    {
        TlsEngineSettings bouncyCastle = TlsEngineSettings.from(bouncyCastleSsl());
        SSLOptions startup = new SSLOptions();
        SSLOptions sameFile = new SSLOptions();
        SSLOptions changedFile = new SSLOptions();
        SslUtils.setKeyStoreConfiguration(startup, store(dualKeyStore), bouncyCastle, 0);
        // A new TlsEngineSettings instance, as created on every reload
        SslUtils.setKeyStoreConfiguration(sameFile, store(dualKeyStore), TlsEngineSettings.from(bouncyCastleSsl()), 0);
        SslUtils.setKeyStoreConfiguration(changedFile, store(dualKeyStore), bouncyCastle, 42);

        assertThat(sameFile.getKeyCertOptions()).isEqualTo(startup.getKeyCertOptions());
        assertThat(sameFile.getKeyCertOptions().hashCode()).isEqualTo(startup.getKeyCertOptions().hashCode());
        assertThat(changedFile.getKeyCertOptions()).isNotEqualTo(startup.getKeyCertOptions());
        assertThat(startup.getKeyCertOptions().copy()).isEqualTo(startup.getKeyCertOptions());
    }

    @Test
    void loadsBouncyCastleKeyStores() throws Exception
    {
        // BCFKS stores need the BouncyCastle provider, which is registered on demand
        KeyStore bcfks = KeyStore.getInstance(SecurityProviders.BCFKS, SecurityProviders.resolve(SecurityProviders.BOUNCY_CASTLE));
        bcfks.load(null, null);
        KeyStore pkcs12 = SslUtils.loadKeyStore(store(pqKeyStore));
        for (String alias : Collections.list(pkcs12.aliases()))
        {
            bcfks.setKeyEntry(alias, pkcs12.getKey(alias, PASSWORD.toCharArray()), PASSWORD.toCharArray(),
                              pkcs12.getCertificateChain(alias));
        }
        Path path = stores.resolve("pq.bcfks");
        try (OutputStream out = Files.newOutputStream(path))
        {
            bcfks.store(out, PASSWORD.toCharArray());
        }

        KeyStore loaded = SslUtils.loadKeyStore(new KeyStoreConfigurationImpl(path.toString(), PASSWORD, SecurityProviders.BCFKS));
        assertThat(loaded.getType()).isEqualTo(SecurityProviders.BCFKS);
        assertThat(Collections.list(loaded.aliases())).containsExactlyElementsOf(Collections.list(bcfks.aliases()));
    }

    private static Object delegateOf(SSLOptions options)
    {
        // SslUtils wraps key cert options to track the key store modification time
        SslUtils.WrappedKeyCertOptions wrapped = (SslUtils.WrappedKeyCertOptions) options.getKeyCertOptions();
        return wrapped.delegate();
    }

    private static SslConfigurationImpl bouncyCastleSsl()
    {
        return SslConfigurationImpl.builder()
                                   .enabled(true)
                                   .jsseProvider(SecurityProviders.BOUNCY_CASTLE_JSSE)
                                   .build();
    }

    private static KeyStoreConfigurationImpl store(Path path)
    {
        return new KeyStoreConfigurationImpl(path.toString(), PASSWORD, "PKCS12");
    }

    private static Path keyStore(String name, CertificateBundle... entries) throws Exception
    {
        KeyStore keyStore = KeyStore.getInstance("PKCS12");
        keyStore.load(null, null);
        int index = 0;
        for (CertificateBundle entry : entries)
        {
            keyStore.setKeyEntry("key-" + index++, entry.keyPair().getPrivate(), PASSWORD.toCharArray(), entry.certificatePath());
        }
        Path path = stores.resolve(name + ".p12");
        try (OutputStream out = Files.newOutputStream(path))
        {
            keyStore.store(out, PASSWORD.toCharArray());
        }
        return path;
    }
}
