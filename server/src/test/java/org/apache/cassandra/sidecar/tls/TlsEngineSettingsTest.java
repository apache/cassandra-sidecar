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

import java.security.KeyStore;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;

import org.junit.jupiter.api.Test;

import io.netty.buffer.ByteBufAllocator;
import io.netty.handler.ssl.OpenSsl;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.vertx.core.net.OpenSSLEngineOptions;
import io.vertx.core.net.SSLEngineOptions;
import org.apache.cassandra.sidecar.config.yaml.SslConfigurationImpl;
import org.apache.cassandra.sidecar.exceptions.ConfigurationException;
import org.bouncycastle.jsse.BCSSLEngine;
import org.bouncycastle.jsse.BCSSLParameters;

import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for {@link TlsEngineSettings}
 */
class TlsEngineSettingsTest
{
    private static final List<String> GROUPS = Arrays.asList("X25519MLKEM768", "x25519", "secp256r1");
    private static final List<String> SCHEMES = Arrays.asList("mldsa65", "ecdsa_secp256r1_sha256");

    @Test
    void defaultConfigurationKeepsTheExistingEngineSelection()
    {
        TlsEngineSettings openSslPreferred = TlsEngineSettings.from(SslConfigurationImpl.builder().enabled(true).build());
        assertThat(openSslPreferred.isDefault()).isTrue();
        assertThat(openSslPreferred.jsseProvider()).isNull();
        if (OpenSsl.isAvailable())
        {
            assertThat(openSslPreferred.engine()).isEqualTo(TlsEngineSettings.Engine.OPENSSL);
            // The exact Vert.x class used before, not the Sidecar subclass
            SSLEngineOptions engineOptions = openSslPreferred.vertxEngineOptions();
            assertThat(engineOptions).isExactlyInstanceOf(OpenSSLEngineOptions.class);
            assertThat(((OpenSSLEngineOptions) engineOptions).isSessionCacheEnabled()).isTrue();
        }

        TlsEngineSettings jdk = TlsEngineSettings.from(SslConfigurationImpl.builder().enabled(true).useOpenSsl(false).build());
        assertThat(jdk.isDefault()).isTrue();
        assertThat(jdk.engine()).isEqualTo(TlsEngineSettings.Engine.JDK);
        // Vert.x keeps its own default JDK engine
        assertThat(jdk.vertxEngineOptions()).isNull();
    }

    @Test
    void defaultSettingsDoNotChangeNettyContexts() throws Exception
    {
        TlsEngineSettings settings = TlsEngineSettings.from(SslConfigurationImpl.builder().enabled(true).build());
        SslContext context = SslContextBuilder.forClient().build();
        assertThat(settings.wrap(context)).isSameAs(context);
    }

    @Test
    void jsseProviderSelectsTheJdkEngineEvenWhenOpenSslIsPreferred()
    {
        TlsEngineSettings settings = TlsEngineSettings.from(bouncyCastle().useOpenSsl(true).build());
        assertThat(settings.isDefault()).isFalse();
        assertThat(settings.engine()).isEqualTo(TlsEngineSettings.Engine.JDK);
        assertThat(settings.jsseProvider()).isNotNull();
        assertThat(settings.jsseProvider().getName()).isEqualTo(SecurityProviders.BOUNCY_CASTLE_JSSE);
        assertThat(settings.vertxEngineOptions()).isInstanceOf(SidecarJdkSSLEngineOptions.class);
    }

    @Test
    void blankJsseProviderIsIgnored()
    {
        TlsEngineSettings settings = TlsEngineSettings.from(SslConfigurationImpl.builder().enabled(true).jsseProvider("  ").build());
        assertThat(settings.jsseProvider()).isNull();
        assertThat(settings.isDefault()).isTrue();
    }

    @Test
    void unknownJsseProviderFailsFast()
    {
        assertThatThrownBy(() -> TlsEngineSettings.from(SslConfigurationImpl.builder().enabled(true).jsseProvider("NoSuchProvider").build()))
        .isInstanceOf(ConfigurationException.class)
        .hasMessageContaining("Security provider 'NoSuchProvider' is not installed");
    }

    @Test
    void signatureSchemesAreRejectedForTheOpenSslEngine()
    {
        assumeTrue(OpenSsl.isAvailable(), "OpenSSL is not available");
        assertThatThrownBy(() -> TlsEngineSettings.from(SslConfigurationImpl.builder().enabled(true).signatureSchemes(SCHEMES).build()))
        .isInstanceOf(ConfigurationException.class)
        .hasMessageContaining("ssl.signature_schemes is not supported by the OpenSSL engine");
    }

    @Test
    void namedGroupsUseTheOpenSslEngineOptions()
    {
        assumeTrue(OpenSsl.isAvailable(), "OpenSSL is not available");
        TlsEngineSettings settings = TlsEngineSettings.from(SslConfigurationImpl.builder().enabled(true).namedGroups(GROUPS).build());
        assertThat(settings.engine()).isEqualTo(TlsEngineSettings.Engine.OPENSSL);
        SSLEngineOptions engineOptions = settings.vertxEngineOptions();
        assertThat(engineOptions).isInstanceOf(SidecarOpenSSLEngineOptions.class);
        assertThat(((OpenSSLEngineOptions) engineOptions).isSessionCacheEnabled()).isTrue();
        assertThat(engineOptions.copy()).isInstanceOf(SidecarOpenSSLEngineOptions.class);
    }

    @Test
    void jdkDefaultProviderRequiresSslParametersSupport()
    {
        // JDK 11 and 17 cannot configure groups or signature schemes per engine
        assumeFalse(hasSslParametersMethod("setNamedGroups"), "The JDK supports SSLParameters#setNamedGroups");
        assertThatThrownBy(() -> TlsEngineSettings.from(SslConfigurationImpl.builder().enabled(true).useOpenSsl(false).namedGroups(GROUPS).build()))
        .isInstanceOf(ConfigurationException.class)
        .hasMessageContaining("ssl.named_groups requires");
    }

    @Test
    void bouncyCastleEnginesEnableTheConfiguredGroupsAndSchemes() throws Exception
    {
        TlsEngineSettings settings = TlsEngineSettings.from(bouncyCastle().namedGroups(GROUPS).signatureSchemes(SCHEMES).build());

        // Server engines, as created by Vert.x through SidecarSslContextFactory
        KeyStore emptyKeyStore = KeyStore.getInstance("PKCS12");
        emptyKeyStore.load(null, null);
        SslContext serverContext = new SidecarSslContextFactory(settings, false)
                                   .forClient(false)
                                   .keyMananagerFactory(settings.keyManagerFactory(emptyKeyStore, new char[0]))
                                   .create();
        assertBouncyCastleParameters(serverContext.newEngine(ByteBufAllocator.DEFAULT));

        // Client engines, as created by the Cassandra driver from a Netty builder
        SslContext clientContext = settings.wrap(settings.configure(SslContextBuilder.forClient()).build());
        SSLEngine clientEngine = clientContext.newEngine(ByteBufAllocator.DEFAULT, "localhost", 9042);
        assertBouncyCastleParameters(clientEngine);

        // Vert.x applies standard SSLParameters after Sidecar configured the engine, which must keep the settings
        SSLParameters parameters = clientEngine.getSSLParameters();
        parameters.setEndpointIdentificationAlgorithm("HTTPS");
        clientEngine.setSSLParameters(parameters);
        assertBouncyCastleParameters(clientEngine);
    }

    @Test
    void bouncyCastleCipherSuitesDefaultToTheProviderDefaults() throws Exception
    {
        TlsEngineSettings settings = TlsEngineSettings.from(bouncyCastle().build());
        SSLEngine engine = new SidecarSslContextFactory(settings, false).forClient(true).create()
                                                                        .newEngine(ByteBufAllocator.DEFAULT);
        assertThat(engine.getEnabledCipherSuites())
        .containsExactlyElementsOf(SidecarSslContextFactory.defaultJdkCipherSuites(settings.jsseProvider()));
    }

    @Test
    void alpnIsRejectedWhenBouncyCastleEnginesNeedParameters()
    {
        TlsEngineSettings settings = TlsEngineSettings.from(bouncyCastle().namedGroups(GROUPS).build());
        assertThatThrownBy(() -> new SidecarSslContextFactory(settings, false).forClient(true)
                                                                            .useAlpn(true)
                                                                            .applicationProtocols(Collections.singletonList("h2"))
                                                                            .create())
        .isInstanceOf(ConfigurationException.class)
        .hasMessageContaining("ALPN is not supported");
    }

    private static void assertBouncyCastleParameters(SSLEngine engine)
    {
        assertThat(engine).isInstanceOf(BCSSLEngine.class);
        BCSSLParameters parameters = ((BCSSLEngine) engine).getParameters();
        assertThat(parameters.getNamedGroups()).containsExactlyElementsOf(GROUPS);
        assertThat(parameters.getSignatureSchemes()).containsExactlyElementsOf(SCHEMES);
    }

    private static SslConfigurationImpl.Builder bouncyCastle()
    {
        return SslConfigurationImpl.builder()
                                   .enabled(true)
                                   .jsseProvider(SecurityProviders.BOUNCY_CASTLE_JSSE)
                                   .namedGroups(Collections.emptyList());
    }

    private static boolean hasSslParametersMethod(String name)
    {
        try
        {
            SSLParameters.class.getMethod(name, String[].class);
            return true;
        }
        catch (NoSuchMethodException e)
        {
            return false;
        }
    }
}
