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

package org.apache.cassandra.sidecar.cluster;

import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.Arrays;
import java.util.List;
import javax.net.ssl.SSLEngine;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.netty.buffer.ByteBufAllocator;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import org.apache.cassandra.sidecar.config.yaml.KeyStoreConfigurationImpl;
import org.apache.cassandra.sidecar.config.yaml.SslConfigurationImpl;
import org.apache.cassandra.testing.utils.tls.CertificateBuilder;
import org.apache.cassandra.testing.utils.tls.CertificateBundle;
import org.bouncycastle.jsse.BCSSLEngine;
import org.bouncycastle.jsse.BCSSLParameters;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests the TLS context that {@link CQLSessionProviderImpl} builds for the Cassandra driver
 */
class CQLSessionProviderImplSslTest
{
    private static final String PASSWORD = "password";
    private static final List<String> GROUPS = Arrays.asList("X25519MLKEM768", "x25519", "secp256r1");
    private static final List<String> SCHEMES = Arrays.asList("mldsa65", "ecdsa_secp256r1_sha256");

    @TempDir
    static Path stores;

    static Path ecKeyStore;
    static Path dualKeyStore;

    @BeforeAll
    static void createKeyStore() throws Exception
    {
        CertificateBundle ecRoot = new CertificateBuilder().subject("CN=EC CA").isCertificateAuthority(true)
                                                           .ecp256Algorithm().buildSelfSigned();
        CertificateBundle pqRoot = new CertificateBuilder().subject("CN=PQ CA").isCertificateAuthority(true)
                                                           .mlDsa65Algorithm().buildSelfSigned();
        CertificateBundle ec = new CertificateBuilder().subject("CN=sidecar").ecp256Algorithm().buildIssuedBy(ecRoot);
        CertificateBundle pq = new CertificateBuilder().subject("CN=sidecar").mlDsa65Algorithm().buildIssuedBy(pqRoot);
        ecKeyStore = keyStore("ec", ec);
        dualKeyStore = keyStore("dual", ec, pq);
    }

    @Test
    void disabledSslCreatesNoContext()
    {
        assertThat(CQLSessionProviderImpl.createSslContext(null)).isNull();
        assertThat(CQLSessionProviderImpl.createSslContext(SslConfigurationImpl.builder().build())).isNull();
    }

    @Test
    void defaultConfigurationKeepsNettyEngineSelection() throws Exception
    {
        // Netty keeps choosing the engine (OpenSSL when available) regardless of use_openssl, as before
        SslContext expected = SslContextBuilder.forClient().build();
        for (boolean useOpenSsl : new boolean[]{ true, false })
        {
            SslConfigurationImpl ssl = SslConfigurationImpl.builder()
                                                           .enabled(true)
                                                           .useOpenSsl(useOpenSsl)
                                                           .keystore(store(ecKeyStore))
                                                           .truststore(store(ecKeyStore))
                                                           .build();
            assertThat(CQLSessionProviderImpl.createSslContext(ssl)).isExactlyInstanceOf(expected.getClass());
        }
    }

    @Test
    void bouncyCastleConfigurationEnablesGroupsAndSchemes()
    {
        // The key store doubles as the trust store, which the BouncyCastle trust managers must accept
        SslConfigurationImpl ssl = SslConfigurationImpl.builder()
                                                       .enabled(true)
                                                       .jsseProvider("BCJSSE")
                                                       .namedGroups(GROUPS)
                                                       .signatureSchemes(SCHEMES)
                                                       .keystore(store(dualKeyStore))
                                                       .truststore(store(dualKeyStore))
                                                       .build();
        SslContext context = CQLSessionProviderImpl.createSslContext(ssl);
        assertThat(context).isNotNull();

        SSLEngine engine = context.newEngine(ByteBufAllocator.DEFAULT, "localhost", 9042);
        assertThat(engine).isInstanceOf(BCSSLEngine.class);
        BCSSLParameters parameters = ((BCSSLEngine) engine).getParameters();
        assertThat(parameters.getNamedGroups()).containsExactlyElementsOf(GROUPS);
        assertThat(parameters.getSignatureSchemes()).containsExactlyElementsOf(SCHEMES);
    }

    private static Path keyStore(String name, CertificateBundle... entries) throws Exception
    {
        KeyStore keyStore = KeyStore.getInstance("PKCS12");
        keyStore.load(null, null);
        for (CertificateBundle entry : entries)
        {
            keyStore.setKeyEntry(entry.signatureAlgorithm(), entry.keyPair().getPrivate(), PASSWORD.toCharArray(),
                                 entry.certificatePath());
        }
        Path path = stores.resolve(name + ".p12");
        try (OutputStream out = Files.newOutputStream(path))
        {
            keyStore.store(out, PASSWORD.toCharArray());
        }
        return path;
    }

    private static KeyStoreConfigurationImpl store(Path path)
    {
        return new KeyStoreConfigurationImpl(path.toString(), PASSWORD, "PKCS12");
    }
}
