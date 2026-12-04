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

import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import javax.net.ssl.SSLHandshakeException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import io.netty.handler.ssl.OpenSsl;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpClient;
import io.vertx.core.http.HttpClientResponse;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.core.http.RequestOptions;
import io.vertx.core.json.JsonObject;
import io.vertx.core.net.PfxOptions;
import io.vertx.core.net.SSLOptions;
import io.vertx.ext.auth.authentication.CertificateCredentials;
import io.vertx.ext.auth.mtls.MutualTlsAuthentication;
import io.vertx.ext.auth.mtls.impl.CertificateValidatorImpl;
import io.vertx.ext.auth.mtls.impl.MutualTlsAuthenticationImpl;
import io.vertx.ext.auth.mtls.impl.MutualTlsUser;
import io.vertx.ext.auth.mtls.impl.SpiffeIdentityExtractor;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.client.WebClientOptions;
import org.apache.cassandra.sidecar.common.server.utils.SecondBoundConfiguration;
import org.apache.cassandra.sidecar.config.SidecarConfiguration;
import org.apache.cassandra.sidecar.config.yaml.KeyStoreConfigurationImpl;
import org.apache.cassandra.sidecar.config.yaml.SidecarClientConfigurationImpl;
import org.apache.cassandra.sidecar.config.yaml.SidecarConfigurationImpl;
import org.apache.cassandra.sidecar.config.yaml.SslConfigurationImpl;
import org.apache.cassandra.sidecar.config.yaml.TestServiceConfiguration;
import org.apache.cassandra.sidecar.server.HttpServerOptionsProvider;
import org.apache.cassandra.sidecar.utils.SidecarClientProvider;
import org.apache.cassandra.testing.utils.tls.CertificateBuilder;
import org.apache.cassandra.testing.utils.tls.CertificateBundle;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.bouncycastle.asn1.x509.SubjectPublicKeyInfo;
import org.bouncycastle.tls.TlsFatalAlertReceived;

import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * End-to-end tests for post-quantum TLS. Each test starts a Vert.x HTTPS server from the options built by
 * {@link HttpServerOptionsProvider}, and connects either with a plain Vert.x client that knows nothing about
 * post-quantum cryptography (a classical client), or with a client built by
 * {@link SidecarClientProvider#webClientOptions}. The server authenticates the client certificate with the mTLS
 * authentication provider used by Sidecar and echoes what it observed.
 *
 * <p>These tests cover the coexistence of classical and post-quantum TLS: a server with both a classical and an
 * ML-DSA certificate serves both kinds of clients, each with the certificate it can verify.
 */
class PostQuantumTlsTest
{
    private static final String PASSWORD = "password";
    private static final String EC_CLIENT_IDENTITY = "spiffe://cassandra/sidecar/client-ec";
    private static final String PQ_CLIENT_IDENTITY = "spiffe://cassandra/sidecar/client-pq";
    // Classical schemes are listed after mldsa65 so the same configuration still serves classical clients
    private static final List<String> SIGNATURE_SCHEMES = Arrays.asList("mldsa65",
                                                                        "ecdsa_secp256r1_sha256",
                                                                        "rsa_pss_rsae_sha256",
                                                                        "rsa_pkcs1_sha256");
    private static final String HYBRID_GROUP = "X25519MLKEM768";

    @TempDir
    static Path stores;

    private static CertificateBundle ecRoot;
    private static CertificateBundle pqRoot;
    private static Path dualServerKeyStore;
    private static Path pqServerKeyStore;
    private static Path ecServerKeyStore;
    private static Path dualTrustStore;
    private static Path ecTrustStore;
    private static Path pqTrustStore;
    private static Path ecClientKeyStore;
    private static Path pqClientKeyStore;
    private static Map<MlDsa, MlDsaStores> mlDsaStores;
    // Trusts the certificate authorities of every ML-DSA parameter set
    private static Path allMlDsaTrustStore;

    Vertx vertx;
    HttpServer server;

    @BeforeAll
    static void createCertificates() throws Exception
    {
        ecRoot = new CertificateBuilder().subject("CN=Classical Test CA").isCertificateAuthority(true)
                                         .ecp256Algorithm().buildSelfSigned();
        pqRoot = new CertificateBuilder().subject("CN=Post-Quantum Test CA").isCertificateAuthority(true)
                                         .mlDsa65Algorithm().buildSelfSigned();

        CertificateBundle ecServer = serverCertificate(new CertificateBuilder().ecp256Algorithm(), ecRoot);
        CertificateBundle pqServer = serverCertificate(new CertificateBuilder().mlDsa65Algorithm(), pqRoot);
        CertificateBundle ecClient = clientCertificate(new CertificateBuilder().ecp256Algorithm(), ecRoot, EC_CLIENT_IDENTITY);
        CertificateBundle pqClient = clientCertificate(new CertificateBuilder().mlDsa65Algorithm(), pqRoot, PQ_CLIENT_IDENTITY);

        dualServerKeyStore = keyStore("dual-server", ecServer, pqServer);
        pqServerKeyStore = keyStore("pq-server", pqServer);
        ecServerKeyStore = keyStore("ec-server", ecServer);
        ecClientKeyStore = keyStore("ec-client", ecClient);
        pqClientKeyStore = keyStore("pq-client", pqClient);
        dualTrustStore = trustStore("dual-trust", ecRoot, pqRoot);
        ecTrustStore = trustStore("ec-trust", ecRoot);
        pqTrustStore = trustStore("pq-trust", pqRoot);

        Map<MlDsa, MlDsaStores> levels = new EnumMap<>(MlDsa.class);
        List<CertificateBundle> mlDsaRoots = new ArrayList<>();
        for (MlDsa mlDsa : MlDsa.values())
        {
            CertificateBundle root = mlDsa.builder().subject("CN=" + mlDsa.parameterSet + " Test CA")
                                          .isCertificateAuthority(true)
                                          .buildSelfSigned();
            mlDsaRoots.add(root);
            levels.put(mlDsa, new MlDsaStores(keyStore(mlDsa.scheme + "-server", serverCertificate(mlDsa.builder(), root)),
                                              keyStore(mlDsa.scheme + "-client",
                                                       clientCertificate(mlDsa.builder(), root, PQ_CLIENT_IDENTITY)),
                                              trustStore(mlDsa.scheme + "-trust", root)));
        }
        mlDsaStores = Collections.unmodifiableMap(levels);
        allMlDsaTrustStore = trustStore("mldsa-trust", mlDsaRoots.toArray(new CertificateBundle[0]));
    }

    @BeforeEach
    void setup()
    {
        vertx = Vertx.vertx();
    }

    @AfterEach
    void tearDown() throws Exception
    {
        vertx.close().toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
    }

    @Test
    void dualCertificateServerServesClassicalClient() throws Exception
    {
        startServer(bouncyCastleServer(dualServerKeyStore).build());

        PeerInfo peer = request(classicalClient());

        assertThat(peer.serverKeyAlgorithm).isEqualTo("EC");
        assertThat(peer.clientKeyAlgorithm).isEqualTo("EC");
        assertThat(peer.identities).containsExactly(EC_CLIENT_IDENTITY);
    }

    @Test
    void dualCertificateServerServesPostQuantumClient() throws Exception
    {
        startServer(bouncyCastleServer(dualServerKeyStore).build());

        PeerInfo peer = request(sidecarClient(postQuantumClient().build()));

        assertThat(peer.serverKeyAlgorithm).startsWith("ML-DSA");
        assertThat(peer.clientKeyAlgorithm).startsWith("ML-DSA");
        assertThat(peer.protocol).isEqualTo("TLSv1.3");
        assertThat(peer.identities).containsExactly(PQ_CLIENT_IDENTITY);
    }

    @Test
    void postQuantumOnlyServerRejectsClassicalClient() throws Exception
    {
        startServer(bouncyCastleServer(pqServerKeyStore).build());

        // A post-quantum client still connects
        assertThat(request(sidecarClient(postQuantumClient().build())).serverKeyAlgorithm).startsWith("ML-DSA");
        // A classical client has no signature scheme in common with the only server certificate
        assertHandshakeFails(() -> request(classicalClient()));
    }

    @Test
    void hybridKeyExchangeWithBouncyCastleEngine() throws Exception
    {
        startServer(bouncyCastleServer(dualServerKeyStore).namedGroups(Collections.singletonList(HYBRID_GROUP)).build());

        PeerInfo peer = request(sidecarClient(postQuantumClient().namedGroups(Collections.singletonList(HYBRID_GROUP)).build()));
        assertThat(peer.identities).containsExactly(PQ_CLIENT_IDENTITY);

        // The server only accepts the hybrid group, so a client restricted to a classical group cannot connect
        SslConfigurationImpl classicalGroupClient = postQuantumClient().namedGroups(Collections.singletonList("x25519")).build();
        assertHandshakeFails(() -> request(sidecarClient(classicalGroupClient)));
    }

    @Test
    void hybridKeyExchangeWithOpenSslEngine() throws Exception
    {
        assumeTrue(OpenSsl.isAvailable(), "OpenSSL is not available");
        SslConfigurationImpl openSslServer = SslConfigurationImpl.builder()
                                                                 .enabled(true)
                                                                 .useOpenSsl(true)
                                                                 .clientAuth("REQUIRED")
                                                                 .namedGroups(Collections.singletonList(HYBRID_GROUP))
                                                                 .keystore(store(ecServerKeyStore))
                                                                 .truststore(store(dualTrustStore))
                                                                 .build();
        startServer(openSslServer);

        // The BouncyCastle engine only enables the ECDSA signature schemes whose curve is an enabled group, so the
        // client keeps secp256r1 to verify the EC server certificate. The hybrid group is still the only group
        // both peers have in common.
        SslConfigurationImpl hybridClient = SslConfigurationImpl.builder()
                                                                .enabled(true)
                                                                .jsseProvider(SecurityProviders.BOUNCY_CASTLE_JSSE)
                                                                .namedGroups(Arrays.asList(HYBRID_GROUP, "secp256r1"))
                                                                .keystore(store(ecClientKeyStore))
                                                                .truststore(store(ecTrustStore))
                                                                .build();
        PeerInfo peer = request(sidecarClient(hybridClient));
        assertThat(peer.serverKeyAlgorithm).isEqualTo("EC");
        assertThat(peer.identities).containsExactly(EC_CLIENT_IDENTITY);

        // A classical client offers no hybrid group, which is the only group the server accepts
        assertHandshakeFails(() -> request(classicalClient()));
    }

    @ParameterizedTest
    @EnumSource(MlDsa.class)
    void mutualTlsWithEachMlDsaParameterSet(MlDsa mlDsa) throws Exception
    {
        MlDsaStores levelStores = mlDsaStores.get(mlDsa);
        List<String> scheme = Collections.singletonList(mlDsa.scheme);
        startServer(mlDsaServer(levelStores.server, levelStores.trust, scheme));

        PeerInfo peer = request(sidecarClient(mlDsaClient(levelStores.client, levelStores.trust, scheme)));

        // The key algorithm name depends on the provider that parsed the certificate, so the parameter set is
        // checked with the object identifier of the public key
        assertThat(peer.serverKeyOid).isEqualTo(mlDsa.oid);
        assertThat(peer.clientKeyOid).isEqualTo(mlDsa.oid);
        assertThat(peer.protocol).isEqualTo("TLSv1.3");
        assertThat(peer.identities).containsExactly(PQ_CLIENT_IDENTITY);
    }

    @Test
    void serverCertificateNeedsTheSignatureSchemeOfItsParameterSet() throws Exception
    {
        MlDsaStores mlDsa87 = mlDsaStores.get(MlDsa.ML_DSA_87);
        startServer(mlDsaServer(mlDsa87.server, mlDsa87.trust, Collections.singletonList("mldsa87")));

        PeerInfo peer = request(sidecarClient(mlDsaClient(mlDsa87.client, mlDsa87.trust,
                                                          Collections.singletonList("mldsa87"))));
        assertThat(peer.serverKeyOid).isEqualTo(MlDsa.ML_DSA_87.oid);

        // Each ML-DSA parameter set is a separate signature scheme, so the server cannot sign with its ML-DSA-87
        // key for a client that only offers mldsa44
        SslConfigurationImpl mlDsa44Client = mlDsaClient(mlDsa87.client, mlDsa87.trust,
                                                         Collections.singletonList("mldsa44"));
        assertAlertReceived(() -> request(sidecarClient(mlDsa44Client)), "handshake_failure(40)");
    }

    @Test
    void clientCertificateNeedsTheSignatureSchemeOfItsParameterSet() throws Exception
    {
        MlDsaStores mlDsa87 = mlDsaStores.get(MlDsa.ML_DSA_87);
        MlDsaStores mlDsa44 = mlDsaStores.get(MlDsa.ML_DSA_44);
        // The ML-DSA-44 client trusts the ML-DSA-87 server and can verify its certificate
        SslConfigurationImpl mlDsa44Client = mlDsaClient(mlDsa44.client, mlDsa87.trust, Arrays.asList("mldsa87", "mldsa44"));

        // The server trusts the client certificate authority, and accepts mldsa44 client signatures
        startServer(mlDsaServer(mlDsa87.server, allMlDsaTrustStore, Arrays.asList("mldsa87", "mldsa44")));
        PeerInfo peer = request(sidecarClient(mlDsa44Client));
        assertThat(peer.serverKeyOid).isEqualTo(MlDsa.ML_DSA_87.oid);
        assertThat(peer.clientKeyOid).isEqualTo(MlDsa.ML_DSA_44.oid);

        // The same server without mldsa44 does not accept the ML-DSA-44 client certificate, so the client sends
        // none and the server, which requires one, aborts the handshake
        server.close().toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
        startServer(mlDsaServer(mlDsa87.server, allMlDsaTrustStore, Collections.singletonList("mldsa87")));
        assertAlertReceived(() -> request(sidecarClient(mlDsa44Client)), "certificate_required(116)");
    }

    @Test
    void reloadsPostQuantumKeyStore() throws Exception
    {
        Path keyStore = stores.resolve("reloaded-server.p12");
        Files.copy(ecServerKeyStore, keyStore);
        SslConfigurationImpl ssl = bouncyCastleServer(keyStore).build();
        startServer(ssl);
        // The client prefers ML-DSA but also accepts classical certificates
        SslConfigurationImpl client = postQuantumClient().signatureSchemes(SIGNATURE_SCHEMES)
                                                         .truststore(store(dualTrustStore))
                                                         .build();
        assertThat(request(sidecarClient(client)).serverKeyAlgorithm).isEqualTo("EC");

        // Rotates to the dual certificate key store, the way KeyStoreCheckPeriodicTask triggers Server#updateSSLOptions
        Files.copy(dualServerKeyStore, keyStore, StandardCopyOption.REPLACE_EXISTING);
        SSLOptions sslOptions = new ReloadingOptionsProvider().sslOptions(ssl, System.currentTimeMillis());
        assertThat(server.updateSSLOptions(sslOptions).toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS))
        .isTrue();

        assertThat(request(sidecarClient(client)).serverKeyAlgorithm).startsWith("ML-DSA");
    }

    private static void assertHandshakeFails(ThrowingCallable request)
    {
        assertThatThrownBy(request).hasCauseInstanceOf(SSLHandshakeException.class);
    }

    /**
     * Asserts that the client received the given TLS alert from the server, so the handshake failed for the expected
     * reason rather than, for example, because the client could not verify the server certificate
     */
    private static void assertAlertReceived(ThrowingCallable request, String alert)
    {
        assertThatThrownBy(request).hasRootCauseInstanceOf(TlsFatalAlertReceived.class)
                                   .hasRootCauseMessage(alert);
    }

    private static SslConfigurationImpl.Builder bouncyCastleServer(Path keyStore)
    {
        return SslConfigurationImpl.builder()
                                   .enabled(true)
                                   .clientAuth("REQUIRED")
                                   .jsseProvider(SecurityProviders.BOUNCY_CASTLE_JSSE)
                                   .signatureSchemes(SIGNATURE_SCHEMES)
                                   .keystore(store(keyStore))
                                   .truststore(store(dualTrustStore));
    }

    private static SslConfigurationImpl.Builder postQuantumClient()
    {
        return SslConfigurationImpl.builder()
                                   .enabled(true)
                                   .jsseProvider(SecurityProviders.BOUNCY_CASTLE_JSSE)
                                   .signatureSchemes(Collections.singletonList("mldsa65"))
                                   .keystore(store(pqClientKeyStore))
                                   .truststore(store(pqTrustStore));
    }

    private static SslConfigurationImpl mlDsaServer(Path keyStore, Path trustStore, List<String> signatureSchemes)
    {
        return SslConfigurationImpl.builder()
                                   .enabled(true)
                                   .clientAuth("REQUIRED")
                                   .jsseProvider(SecurityProviders.BOUNCY_CASTLE_JSSE)
                                   .signatureSchemes(signatureSchemes)
                                   .keystore(store(keyStore))
                                   .truststore(store(trustStore))
                                   .build();
    }

    private static SslConfigurationImpl mlDsaClient(Path keyStore, Path trustStore, List<String> signatureSchemes)
    {
        return SslConfigurationImpl.builder()
                                   .enabled(true)
                                   .jsseProvider(SecurityProviders.BOUNCY_CASTLE_JSSE)
                                   .signatureSchemes(signatureSchemes)
                                   .keystore(store(keyStore))
                                   .truststore(store(trustStore))
                                   .build();
    }

    /**
     * @return the object identifier of the algorithm of the certificate public key
     */
    private static String publicKeyOid(X509Certificate certificate)
    {
        return SubjectPublicKeyInfo.getInstance(certificate.getPublicKey().getEncoded()).getAlgorithm().getAlgorithm().getId();
    }

    private static KeyStoreConfigurationImpl store(Path path)
    {
        return new KeyStoreConfigurationImpl(path.toString(), PASSWORD, "PKCS12", SecondBoundConfiguration.ZERO);
    }

    /**
     * @return a client that only uses the JVM default TLS engine and classical certificates, like the clients
     * deployed before post-quantum support existed
     */
    private WebClientOptions classicalClient()
    {
        WebClientOptions options = new WebClientOptions().setSsl(true);
        options.setKeyCertOptions(new PfxOptions().setPath(ecClientKeyStore.toString()).setPassword(PASSWORD));
        options.setTrustOptions(new PfxOptions().setPath(ecTrustStore.toString()).setPassword(PASSWORD));
        return options;
    }

    private static WebClientOptions sidecarClient(SslConfigurationImpl ssl)
    {
        return SidecarClientProvider.webClientOptions(new SidecarClientConfigurationImpl(ssl));
    }

    private void startServer(SslConfigurationImpl ssl) throws Exception
    {
        SidecarConfiguration configuration = SidecarConfigurationImpl.builder()
                                                                     .serviceConfiguration(TestServiceConfiguration.newInstance())
                                                                     .sslConfiguration(ssl)
                                                                     .build();
        HttpServerOptions options = new HttpServerOptionsProvider().apply(configuration);
        MutualTlsAuthentication authentication = new MutualTlsAuthenticationImpl(vertx,
                                                                                 new CertificateValidatorImpl(),
                                                                                 new SpiffeIdentityExtractor());
        Router router = Router.router(vertx);
        router.get("/peer").handler(ctx -> {
            CertificateCredentials credentials = CertificateCredentials.fromHttpRequest(ctx.request());
            authentication.authenticate(credentials)
                          .onSuccess(user -> ctx.json(new JsonObject()
                                                      .put("protocol", ctx.request().sslSession().getProtocol())
                                                      .put("clientKeyAlgorithm", credentials.peerCertificate().getPublicKey().getAlgorithm())
                                                      .put("clientKeyOid", publicKeyOid((X509Certificate) credentials.peerCertificate()))
                                                      .put("identities", ((MutualTlsUser) user).identities())))
                          .onFailure(ctx::fail);
        });
        server = vertx.createHttpServer(options)
                      .requestHandler(router)
                      .listen(0, "localhost")
                      .toCompletionStage()
                      .toCompletableFuture()
                      .get(30, TimeUnit.SECONDS);
    }

    private PeerInfo request(WebClientOptions clientOptions) throws Exception
    {
        // The core HTTP client exposes the TLS connection, so the test can inspect the server certificate
        HttpClient client = vertx.createHttpClient(clientOptions);
        try
        {
            Future<PeerInfo> response
            = client.request(new RequestOptions().setMethod(HttpMethod.GET)
                                                 .setHost("localhost")
                                                 .setPort(server.actualPort())
                                                 .setURI("/peer"))
                    .compose(request -> request.send())
                    .compose(this::peerInfo);
            return response.toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
        }
        finally
        {
            client.close();
        }
    }

    private Future<PeerInfo> peerInfo(HttpClientResponse response)
    {
        assertThat(response.statusCode()).isEqualTo(200);
        X509Certificate serverCertificate;
        try
        {
            serverCertificate = (X509Certificate) response.request().connection().peerCertificates().get(0);
        }
        catch (Exception e)
        {
            return Future.failedFuture(e);
        }
        return response.body().map(body -> {
            JsonObject json = body.toJsonObject();
            PeerInfo info = new PeerInfo();
            info.serverKeyAlgorithm = serverCertificate.getPublicKey().getAlgorithm();
            info.serverKeyOid = publicKeyOid(serverCertificate);
            info.clientKeyAlgorithm = json.getString("clientKeyAlgorithm");
            info.clientKeyOid = json.getString("clientKeyOid");
            info.protocol = json.getString("protocol");
            info.identities = json.getJsonArray("identities").getList();
            return info;
        });
    }

    private static CertificateBundle serverCertificate(CertificateBuilder builder, CertificateBundle issuer) throws Exception
    {
        return builder.subject("CN=localhost")
                      .addSanDnsName("localhost")
                      .addSanIpAddress("127.0.0.1")
                      .alias("server")
                      .buildIssuedBy(issuer);
    }

    private static CertificateBundle clientCertificate(CertificateBuilder builder,
                                                       CertificateBundle issuer,
                                                       String identity) throws Exception
    {
        return builder.subject("CN=client")
                      .addSanUriName(identity)
                      .alias("client")
                      .buildIssuedBy(issuer);
    }

    private static Path keyStore(String name, CertificateBundle... entries) throws Exception
    {
        KeyStore keyStore = KeyStore.getInstance("PKCS12");
        keyStore.load(null, null);
        for (CertificateBundle entry : entries)
        {
            String alias = entry.certificate().getPublicKey().getAlgorithm().toLowerCase();
            keyStore.setKeyEntry(alias, entry.keyPair().getPrivate(), PASSWORD.toCharArray(), entry.certificatePath());
        }
        return write(name, keyStore);
    }

    private static Path trustStore(String name, CertificateBundle... roots) throws Exception
    {
        KeyStore keyStore = KeyStore.getInstance("PKCS12");
        keyStore.load(null, null);
        for (CertificateBundle root : roots)
        {
            keyStore.setCertificateEntry(root.certificate().getSubjectX500Principal().getName(), root.certificate());
        }
        return write(name, keyStore);
    }

    private static Path write(String name, KeyStore keyStore) throws Exception
    {
        Path path = stores.resolve(name + ".p12");
        try (OutputStream out = Files.newOutputStream(path))
        {
            keyStore.store(out, PASSWORD.toCharArray());
        }
        return path;
    }

    /**
     * Builds the SSL options the same way {@link org.apache.cassandra.sidecar.server.Server#updateSSLOptions} does
     */
    private static class ReloadingOptionsProvider extends HttpServerOptionsProvider
    {
        SSLOptions sslOptions(SslConfigurationImpl ssl, long timestamp)
        {
            SSLOptions options = new SSLOptions();
            configureSSLOptions(options, ssl, timestamp);
            return options;
        }
    }

    /**
     * The ML-DSA parameter sets (FIPS 204), with their TLS signature scheme and public key object identifier
     */
    enum MlDsa
    {
        ML_DSA_44("ML-DSA-44", "mldsa44", "2.16.840.1.101.3.4.3.17", () -> new CertificateBuilder().mlDsa44Algorithm()),
        ML_DSA_65("ML-DSA-65", "mldsa65", "2.16.840.1.101.3.4.3.18", () -> new CertificateBuilder().mlDsa65Algorithm()),
        ML_DSA_87("ML-DSA-87", "mldsa87", "2.16.840.1.101.3.4.3.19", () -> new CertificateBuilder().mlDsa87Algorithm());

        final String parameterSet;
        final String scheme;
        final String oid;
        private final Supplier<CertificateBuilder> builder;

        MlDsa(String parameterSet, String scheme, String oid, Supplier<CertificateBuilder> builder)
        {
            this.parameterSet = parameterSet;
            this.scheme = scheme;
            this.oid = oid;
            this.builder = builder;
        }

        CertificateBuilder builder()
        {
            return builder.get();
        }
    }

    private static class MlDsaStores
    {
        final Path server;
        final Path client;
        final Path trust;

        MlDsaStores(Path server, Path client, Path trust)
        {
            this.server = server;
            this.client = client;
            this.trust = trust;
        }
    }

    private static class PeerInfo
    {
        String serverKeyAlgorithm;
        String serverKeyOid;
        String clientKeyAlgorithm;
        String clientKeyOid;
        String protocol;
        List<Object> identities;
    }
}
