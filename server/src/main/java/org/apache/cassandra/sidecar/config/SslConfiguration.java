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

package org.apache.cassandra.sidecar.config;

import java.util.Collections;
import java.util.List;

import org.apache.cassandra.sidecar.common.server.utils.SecondBoundConfiguration;

/**
 * Encapsulates SSL Configuration
 */
public interface SslConfiguration
{
    /**
     * @return {@code true} if SSL is enabled, {@code false} otherwise
     */
    boolean enabled();

    /**
     * Returns {@code true} if the OpenSSL engine should be preferred, {@code false} otherwise.
     *
     * <br><b>Note:</b> The OpenSSL engine will only be enabled if the native libraries for OpenSSL have
     * been loaded correctly.
     *
     * @return {@code true} if the OpenSSL engine should be used, {@code false} otherwise
     */
    boolean preferOpenSSL();

    /**
     * @return the configuration for the SSL handshake timeout
     */
    SecondBoundConfiguration handshakeTimeout();

    /**
     * Returns the client authentication mode. Valid values are {@code NONE}, {@code REQUEST}, and {@code REQUIRED}.
     * When the authentication mode is set to {@code REQUIRED} then server will require the SSL certificate to be
     * presented, otherwise it won't accept the request. When the authentication mode is set to {@code REQUEST}, the
     * certificate is optional.
     *
     * @return the client authentication mode
     */
    String clientAuth();

    /**
     * Return a list of the enabled cipher suites. The list of cipher suites must be provided in the
     * desired order for its intended use.
     *
     * @return the enabled cipher suites
     */
    List<String> cipherSuites();

    /**
     * Returns a list of enabled SSL/TLS protocols. The list of accepted protocols must be provided in the
     * desired order of use.
     *
     * @return the enabled SSL/TLS protocols
     */
    List<String> secureTransportProtocols();

    /**
     * Returns the name of the JSSE security provider that creates the TLS engine, or {@code null} to keep the
     * default engine selection driven by {@link #preferOpenSSL()}.
     *
     * <p>When a provider is configured, the OpenSSL engine is not used: the {@link javax.net.ssl.SSLContext},
     * the key managers and the trust managers are all created from this provider. The value {@code BCJSSE}
     * selects the BouncyCastle JSSE provider, which is registered on demand. It supports post-quantum
     * ML-DSA certificates and ML-KEM hybrid key exchange on JDKs that do not support them natively.
     *
     * @return the name of the JSSE provider, or {@code null} when the default engine selection applies
     */
    default String jsseProvider()
    {
        return null;
    }

    /**
     * Returns the TLS key exchange groups (for example {@code X25519MLKEM768}, {@code X25519},
     * {@code secp256r1}) to enable, in order of preference. An empty list keeps the engine defaults.
     *
     * <p>Peers negotiate the first group they have in common, so listing a post-quantum hybrid group first,
     * followed by classical groups, enables post-quantum key exchange for peers that support it without
     * breaking peers that do not.
     *
     * @return the enabled key exchange groups in order of preference, or an empty list for engine defaults
     */
    default List<String> namedGroups()
    {
        return Collections.emptyList();
    }

    /**
     * Returns the TLS signature schemes (for example {@code mldsa65}, {@code ecdsa_secp256r1_sha256},
     * {@code rsa_pss_rsae_sha256}) to enable, in order of preference. An empty list keeps the engine defaults.
     *
     * <p>Signature schemes decide which certificates can be used during the handshake. ML-DSA certificates
     * require the ML-DSA schemes to be listed explicitly, because the BouncyCastle JSSE provider does not
     * enable them by default. Only JDK engines (see {@link #jsseProvider()}) support this setting.
     *
     * @return the enabled signature schemes in order of preference, or an empty list for engine defaults
     */
    default List<String> signatureSchemes()
    {
        return Collections.emptyList();
    }

    /**
     * @return {@code true} if the keystore is configured, and the {@link KeyStoreConfiguration#path()} and
     * {@link KeyStoreConfiguration#password()} parameters are provided
     */
    default boolean isKeystoreConfigured()
    {
        return keystore() != null && keystore().isConfigured();
    }

    /**
     * @return the configuration for the keystore
     */
    KeyStoreConfiguration keystore();

    /**
     * @return {@code true} if the truststore is configured, and the {@link KeyStoreConfiguration#path()} and
     * {@link KeyStoreConfiguration#password()} parameters are provided
     */
    default boolean isTrustStoreConfigured()
    {
        return truststore() != null && truststore().isConfigured();
    }

    /**
     * @return the configuration for the truststore
     */
    KeyStoreConfiguration truststore();
}
