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

package org.apache.cassandra.sidecar.config.yaml;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;

import org.apache.cassandra.sidecar.common.server.utils.SecondBoundConfiguration;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link SslConfigurationImpl}
 */
class SslConfigurationImplTest
{
    @Test
    void testDefaults()
    {
        SslConfigurationImpl sslConfiguration = new SslConfigurationImpl();
        assertThat(sslConfiguration).isNotNull();
        assertThat(sslConfiguration.enabled()).isFalse();
        assertThat(sslConfiguration.preferOpenSSL()).isTrue();
        assertThat(sslConfiguration.handshakeTimeout().quantity()).isEqualTo(10);
        assertThat(sslConfiguration.handshakeTimeout().unit()).isEqualTo(TimeUnit.SECONDS);
        assertThat(sslConfiguration.clientAuth()).isEqualTo("NONE");
        assertThat(sslConfiguration.cipherSuites()).isEmpty();
        assertThat(sslConfiguration.secureTransportProtocols()).containsExactly("TLSv1.2", "TLSv1.3");
        assertThat(sslConfiguration.keystore()).isNull();
        assertThat(sslConfiguration.isTrustStoreConfigured()).isFalse();
        assertThat(sslConfiguration.truststore()).isNull();
        assertThat(sslConfiguration.jsseProvider()).isNull();
        assertThat(sslConfiguration.namedGroups()).isEmpty();
        assertThat(sslConfiguration.signatureSchemes()).isEmpty();
    }

    @Test
    void testBuilderCopiesPostQuantumOptions()
    {
        List<String> groups = new ArrayList<>(Arrays.asList("X25519MLKEM768", "x25519"));
        List<String> schemes = new ArrayList<>(Arrays.asList("mldsa65", "ecdsa_secp256r1_sha256"));
        SslConfigurationImpl sslConfiguration = SslConfigurationImpl.builder()
                                                                    .jsseProvider("BCJSSE")
                                                                    .namedGroups(groups)
                                                                    .signatureSchemes(schemes)
                                                                    .build();
        groups.clear();
        schemes.clear();
        assertThat(sslConfiguration.jsseProvider()).isEqualTo("BCJSSE");
        assertThat(sslConfiguration.namedGroups()).containsExactly("X25519MLKEM768", "x25519");
        assertThat(sslConfiguration.signatureSchemes()).containsExactly("mldsa65", "ecdsa_secp256r1_sha256");
    }

    @Test
    void testKeyStoreProviderDefaultsToNull()
    {
        assertThat(new KeyStoreConfigurationImpl().provider()).isNull();
        assertThat(new KeyStoreConfigurationImpl("path", "password", "PKCS12").provider()).isNull();
        assertThat(new KeyStoreConfigurationImpl("path", "password", "PKCS12", "BC", SecondBoundConfiguration.ZERO).provider())
        .isEqualTo("BC");
        // A blank provider, for example from a templated configuration, means no provider
        assertThat(new KeyStoreConfigurationImpl("path", "password", "PKCS12", "  ", SecondBoundConfiguration.ZERO).provider())
        .isNull();
    }
}
