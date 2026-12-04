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

package org.apache.cassandra.sidecar.tls;

import java.nio.ByteBuffer;
import java.security.Key;
import java.security.KeyFactory;
import java.security.KeyFactorySpi;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.Provider;
import java.security.PublicKey;
import java.security.Security;
import java.security.spec.InvalidKeySpecException;
import java.security.spec.KeySpec;
import java.util.Collections;
import java.util.function.Supplier;
import java.util.stream.Stream;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult.HandshakeStatus;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import org.apache.cassandra.sidecar.config.yaml.SslConfigurationImpl;
import org.apache.cassandra.testing.utils.tls.CertificateBuilder;
import org.apache.cassandra.testing.utils.tls.CertificateBundle;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests the BouncyCastle JSSE engine with ML-DSA private keys that another security provider decoded. JDKs with
 * native ML-DSA support (JDK 24, and updates of older JDKs that include the backport) decode the ML-DSA keys of
 * PKCS12 key stores into their own key class, which the BouncyCastle TLS engine cannot sign with. A test provider
 * registered before every other provider plays the part of such a JDK.
 */
class ForeignMlDsaKeysTest
{
    private static final char[] PASSWORD = "password".toCharArray();
    private static final String FOREIGN_PROVIDER = "SidecarTestForeignMlDsa";

    @BeforeAll
    static void registerForeignProvider()
    {
        // The delegate key factories of the foreign provider come from BouncyCastle
        SecurityProviders.resolve(SecurityProviders.BOUNCY_CASTLE);
        Security.insertProviderAt(new ForeignMlDsaProvider(), 1);
    }

    @AfterAll
    static void removeForeignProvider()
    {
        Security.removeProvider(FOREIGN_PROVIDER);
    }

    static Stream<Arguments> parameterSets()
    {
        return Stream.of(Arguments.of("mldsa44", (Supplier<CertificateBuilder>) () -> new CertificateBuilder().mlDsa44Algorithm()),
                         Arguments.of("mldsa65", (Supplier<CertificateBuilder>) () -> new CertificateBuilder().mlDsa65Algorithm()),
                         Arguments.of("mldsa87", (Supplier<CertificateBuilder>) () -> new CertificateBuilder().mlDsa87Algorithm()));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("parameterSets")
    void bouncyCastleEngineSignsWithForeignMlDsaKeys(String scheme, Supplier<CertificateBuilder> builder) throws Exception
    {
        CertificateBundle root = builder.get().subject("CN=Test CA").isCertificateAuthority(true).buildSelfSigned();
        CertificateBundle server = builder.get().subject("CN=localhost").addSanDnsName("localhost").buildIssuedBy(root);

        // The JDK PKCS12 store decodes its keys with the first installed provider that supports their algorithm
        KeyStore keyStore = KeyStore.getInstance("PKCS12");
        keyStore.load(null, null);
        keyStore.setKeyEntry("server", server.keyPair().getPrivate(), PASSWORD, server.certificatePath());
        assertThat(keyStore.getKey("server", PASSWORD)).as("the store hands out foreign keys")
                                                     .isInstanceOf(ForeignPrivateKey.class);
        KeyStore trustStore = KeyStore.getInstance("PKCS12");
        trustStore.load(null, null);
        trustStore.setCertificateEntry("ca", root.certificate());

        TlsEngineSettings settings = TlsEngineSettings.from(SslConfigurationImpl.builder()
                                                                                .enabled(true)
                                                                                .jsseProvider(SecurityProviders.BOUNCY_CASTLE_JSSE)
                                                                                .signatureSchemes(Collections.singletonList(scheme))
                                                                                .build());
        SSLContext serverContext = SSLContext.getInstance("TLSv1.3", settings.jsseProvider());
        serverContext.init(settings.keyManagerFactory(keyStore, PASSWORD).getKeyManagers(), null, null);
        SSLContext clientContext = SSLContext.getInstance("TLSv1.3", settings.jsseProvider());
        clientContext.init(null, settings.trustManagerFactory(trustStore).getTrustManagers(), null);

        SSLEngine serverEngine = serverContext.createSSLEngine();
        serverEngine.setUseClientMode(false);
        settings.customize(serverEngine);
        SSLEngine clientEngine = clientContext.createSSLEngine("localhost", 443);
        clientEngine.setUseClientMode(true);
        settings.customize(clientEngine);

        handshake(clientEngine, serverEngine);

        assertThat(clientEngine.getSession().getPeerCertificates()[0].getEncoded())
        .isEqualTo(server.certificate().getEncoded());
    }

    private static void handshake(SSLEngine client, SSLEngine server) throws Exception
    {
        ByteBuffer clientToServer = ByteBuffer.allocate(1 << 16);
        ByteBuffer serverToClient = ByteBuffer.allocate(1 << 16);
        ByteBuffer clientData = ByteBuffer.allocate(1 << 16);
        ByteBuffer serverData = ByteBuffer.allocate(1 << 16);
        ByteBuffer empty = ByteBuffer.allocate(0);
        client.beginHandshake();
        server.beginHandshake();
        for (int i = 0; i < 100 && !(finished(client) && finished(server)); i++)
        {
            client.wrap(empty, clientToServer);
            server.wrap(empty, serverToClient);
            clientToServer.flip();
            serverToClient.flip();
            server.unwrap(clientToServer, serverData);
            client.unwrap(serverToClient, clientData);
            clientToServer.compact();
            serverToClient.compact();
            runDelegatedTasks(client);
            runDelegatedTasks(server);
        }
        assertThat(finished(client) && finished(server)).as("the handshake finished").isTrue();
    }

    private static boolean finished(SSLEngine engine)
    {
        HandshakeStatus status = engine.getHandshakeStatus();
        return status == HandshakeStatus.NOT_HANDSHAKING || status == HandshakeStatus.FINISHED;
    }

    private static void runDelegatedTasks(SSLEngine engine)
    {
        Runnable task;
        while ((task = engine.getDelegatedTask()) != null)
        {
            task.run();
        }
    }

    /**
     * A provider whose ML-DSA key factory returns private keys of a class that BouncyCastle does not know, like
     * the ML-DSA keys of a JDK with native ML-DSA support
     */
    private static final class ForeignMlDsaProvider extends Provider
    {
        private static final long serialVersionUID = 1L;

        ForeignMlDsaProvider()
        {
            super(FOREIGN_PROVIDER, "1.0", "Decodes ML-DSA private keys into a key class unknown to BouncyCastle");
            put("KeyFactory.ML-DSA", ForeignMlDsaKeyFactory.class.getName());
            for (String alias : new String[]{ "ML-DSA-44", "ML-DSA-65", "ML-DSA-87" })
            {
                put("Alg.Alias.KeyFactory." + alias, "ML-DSA");
            }
            for (String arc : new String[]{ "17", "18", "19" })
            {
                put("Alg.Alias.KeyFactory.2.16.840.1.101.3.4.3." + arc, "ML-DSA");
                put("Alg.Alias.KeyFactory.OID.2.16.840.1.101.3.4.3." + arc, "ML-DSA");
            }
        }
    }

    /**
     * Decodes keys with BouncyCastle, and hides the private keys behind {@link ForeignPrivateKey}
     */
    public static final class ForeignMlDsaKeyFactory extends KeyFactorySpi
    {
        private final KeyFactory delegate;

        public ForeignMlDsaKeyFactory() throws Exception
        {
            delegate = KeyFactory.getInstance("ML-DSA", SecurityProviders.resolve(SecurityProviders.BOUNCY_CASTLE));
        }

        @Override
        protected PublicKey engineGeneratePublic(KeySpec keySpec) throws InvalidKeySpecException
        {
            return delegate.generatePublic(keySpec);
        }

        @Override
        protected PrivateKey engineGeneratePrivate(KeySpec keySpec) throws InvalidKeySpecException
        {
            return new ForeignPrivateKey(delegate.generatePrivate(keySpec));
        }

        @Override
        protected <T extends KeySpec> T engineGetKeySpec(Key key, Class<T> keySpec) throws InvalidKeySpecException
        {
            return delegate.getKeySpec(key, keySpec);
        }

        @Override
        protected Key engineTranslateKey(Key key)
        {
            return key;
        }
    }

    /**
     * A private key with the encoding of an ML-DSA key, of a class that BouncyCastle cannot sign with. Like the
     * ML-DSA keys of the JDK, it reports the algorithm family rather than the parameter set.
     */
    static final class ForeignPrivateKey implements PrivateKey
    {
        private static final long serialVersionUID = 1L;

        private final byte[] encoded;

        ForeignPrivateKey(PrivateKey key)
        {
            this.encoded = key.getEncoded();
        }

        @Override
        public String getAlgorithm()
        {
            return "ML-DSA";
        }

        @Override
        public String getFormat()
        {
            return "PKCS#8";
        }

        @Override
        public byte[] getEncoded()
        {
            return encoded.clone();
        }
    }
}
