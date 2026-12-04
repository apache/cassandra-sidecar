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

import java.io.ByteArrayInputStream;
import java.lang.reflect.Method;
import java.security.GeneralSecurityException;
import java.security.Key;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.Provider;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManagerFactory;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.netty.handler.ssl.DelegatingSslContext;
import io.netty.handler.ssl.OpenSsl;
import io.netty.handler.ssl.OpenSslContextOption;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslProvider;
import io.vertx.core.net.OpenSSLEngineOptions;
import io.vertx.core.net.SSLEngineOptions;
import org.apache.cassandra.sidecar.config.SslConfiguration;
import org.apache.cassandra.sidecar.exceptions.ConfigurationException;
import org.bouncycastle.asn1.pkcs.PrivateKeyInfo;
import org.bouncycastle.jsse.BCSSLEngine;
import org.bouncycastle.jsse.BCSSLParameters;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * The TLS engine settings resolved from an {@link SslConfiguration}: which engine (OpenSSL or JDK) creates the
 * TLS connections, which JSSE provider backs the JDK engine, and the key exchange groups and signature schemes
 * that the engine enables.
 *
 * <p>When the configuration sets none of {@link SslConfiguration#jsseProvider()},
 * {@link SslConfiguration#namedGroups()} or {@link SslConfiguration#signatureSchemes()}, the settings are
 * {@link #isDefault() default} and callers keep the TLS setup they had before these options existed.
 */
public final class TlsEngineSettings
{
    private static final Logger LOGGER = LoggerFactory.getLogger(TlsEngineSettings.class);

    /**
     * The engine that creates the TLS connections
     */
    public enum Engine
    {
        OPENSSL,
        JDK
    }

    // Available since JDK 20 and JDK 19 respectively. Looked up reflectively because Sidecar compiles for JDK 11.
    private static final Method SET_NAMED_GROUPS = findSslParametersMethod("setNamedGroups");
    private static final Method SET_SIGNATURE_SCHEMES = findSslParametersMethod("setSignatureSchemes");

    private final Engine engine;
    @Nullable
    private final Provider jsseProvider;
    private final List<String> namedGroups;
    private final List<String> signatureSchemes;

    private TlsEngineSettings(Engine engine,
                              @Nullable Provider jsseProvider,
                              List<String> namedGroups,
                              List<String> signatureSchemes)
    {
        this.engine = engine;
        this.jsseProvider = jsseProvider;
        this.namedGroups = Collections.unmodifiableList(namedGroups);
        this.signatureSchemes = Collections.unmodifiableList(signatureSchemes);
    }

    /**
     * Resolves and validates the TLS engine settings for the given configuration. A configured JSSE provider is
     * registered if it is not installed yet (see {@link SecurityProviders#resolve(String)}).
     *
     * @param ssl the SSL configuration
     * @return the resolved settings
     * @throws ConfigurationException when the configuration asks for something the resolved engine cannot do
     */
    public static TlsEngineSettings from(@NotNull SslConfiguration ssl)
    {
        Objects.requireNonNull(ssl, "ssl configuration must be provided");
        List<String> namedGroups = nullToEmpty(ssl.namedGroups());
        List<String> signatureSchemes = nullToEmpty(ssl.signatureSchemes());
        String jsseProviderName = ssl.jsseProvider();

        if (jsseProviderName != null && !jsseProviderName.trim().isEmpty())
        {
            Provider provider = SecurityProviders.resolve(jsseProviderName.trim());
            TlsEngineSettings settings = new TlsEngineSettings(Engine.JDK, provider, namedGroups, signatureSchemes);
            settings.validateJdkEngine();
            return settings;
        }

        if (ssl.preferOpenSSL() && OpenSsl.isAvailable())
        {
            if (!signatureSchemes.isEmpty())
            {
                throw new ConfigurationException("ssl.signature_schemes is not supported by the OpenSSL engine. " +
                                                 "Configure ssl.jsse_provider (for example " +
                                                 SecurityProviders.BOUNCY_CASTLE_JSSE + ") or set " +
                                                 "ssl.use_openssl to false");
            }
            return new TlsEngineSettings(Engine.OPENSSL, null, namedGroups, signatureSchemes);
        }

        TlsEngineSettings settings = new TlsEngineSettings(Engine.JDK, null, namedGroups, signatureSchemes);
        settings.validateJdkEngine();
        return settings;
    }

    /**
     * @return the engine that creates the TLS connections
     */
    public Engine engine()
    {
        return engine;
    }

    /**
     * @return the JSSE provider that backs the JDK engine, or {@code null} for the JVM default provider
     */
    @Nullable
    public Provider jsseProvider()
    {
        return jsseProvider;
    }

    /**
     * @return the key exchange groups to enable, or an empty list for the engine defaults
     */
    public List<String> namedGroups()
    {
        return namedGroups;
    }

    /**
     * @return the signature schemes to enable, or an empty list for the engine defaults
     */
    public List<String> signatureSchemes()
    {
        return signatureSchemes;
    }

    /**
     * @return {@code true} when none of the post-quantum related options are configured, so the TLS setup must
     * stay exactly as it was before these options were introduced
     */
    public boolean isDefault()
    {
        return jsseProvider == null && namedGroups.isEmpty() && signatureSchemes.isEmpty();
    }

    /**
     * Returns the Vert.x engine options that implement these settings, or {@code null} when Vert.x should use
     * its default JDK engine.
     *
     * @return the Vert.x engine options, or {@code null} for the Vert.x default
     */
    @Nullable
    public SSLEngineOptions vertxEngineOptions()
    {
        if (engine == Engine.OPENSSL)
        {
            return namedGroups.isEmpty()
                   ? new OpenSSLEngineOptions().setSessionCacheEnabled(true)
                   : new SidecarOpenSSLEngineOptions(this).setSessionCacheEnabled(true);
        }
        return isDefault() ? null : new SidecarJdkSSLEngineOptions(this);
    }

    /**
     * Creates a key manager factory from the configured JSSE provider, or with the JVM default algorithm when no
     * provider is configured. The BouncyCastle JSSE engine needs its own key managers to select ML-DSA keys.
     *
     * @param keyStore the key store
     * @param password the password of the keys in the store
     * @return the initialized key manager factory
     * @throws Exception when the factory cannot be created or initialized
     */
    public KeyManagerFactory keyManagerFactory(KeyStore keyStore, char[] password) throws Exception
    {
        KeyManagerFactory factory = jsseProvider != null && jsseProvider.getService("KeyManagerFactory", "PKIX") != null
                                    ? KeyManagerFactory.getInstance("PKIX", jsseProvider)
                                    : KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        factory.init(isBouncyCastleJsse() ? withBouncyCastleCertificates(keyStore, password, false) : keyStore, password);
        return factory;
    }

    /**
     * Creates a trust manager factory from the configured JSSE provider, or with the JVM default algorithm when
     * no provider is configured.
     *
     * @param trustStore the trust store
     * @return the initialized trust manager factory
     * @throws Exception when the factory cannot be created or initialized
     */
    public TrustManagerFactory trustManagerFactory(KeyStore trustStore) throws Exception
    {
        TrustManagerFactory factory = jsseProvider != null && jsseProvider.getService("TrustManagerFactory", "PKIX") != null
                                      ? TrustManagerFactory.getInstance("PKIX", jsseProvider)
                                      : TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        factory.init(isBouncyCastleJsse() ? withBouncyCastleCertificates(trustStore, null, true) : trustStore);
        return factory;
    }

    /**
     * Configures the Netty {@link SslContextBuilder} with the engine, the JSSE provider, and the OpenSSL key
     * exchange groups. Settings that the JDK engine applies per connection are applied by
     * {@link #wrap(SslContext)}.
     *
     * @param builder the builder to configure
     * @return the same builder
     */
    public SslContextBuilder configure(SslContextBuilder builder)
    {
        if (engine == Engine.OPENSSL)
        {
            builder.sslProvider(SslProvider.OPENSSL);
            if (!namedGroups.isEmpty())
            {
                builder.option(OpenSslContextOption.GROUPS, namedGroups.toArray(new String[0]));
            }
        }
        else
        {
            builder.sslProvider(SslProvider.JDK);
            if (jsseProvider != null)
            {
                builder.sslContextProvider(jsseProvider);
            }
        }
        return builder;
    }

    /**
     * Wraps the context so that every JDK engine it creates enables the configured key exchange groups and
     * signature schemes. Contexts that need no per-connection settings are returned unchanged.
     *
     * @param context the context built with {@link #configure(SslContextBuilder)}
     * @return the context to use
     */
    public SslContext wrap(SslContext context)
    {
        if (!customizesJdkEngines())
        {
            return context;
        }
        return new DelegatingSslContext(context)
        {
            @Override
            protected void initEngine(SSLEngine sslEngine)
            {
                customize(sslEngine);
            }
        };
    }

    /**
     * @return {@code true} when every JDK engine must be configured after it is created, to enable the configured
     * key exchange groups or signature schemes
     */
    boolean customizesJdkEngines()
    {
        return engine == Engine.JDK && (!namedGroups.isEmpty() || !signatureSchemes.isEmpty());
    }

    /**
     * @return {@code true} when the JDK engines are created by the BouncyCastle JSSE provider
     */
    boolean isBouncyCastleJsse()
    {
        return jsseProvider != null && SecurityProviders.BOUNCY_CASTLE_JSSE.equals(jsseProvider.getName());
    }

    /**
     * Enables the configured key exchange groups and signature schemes on a JDK engine.
     *
     * <p>The BouncyCastle engine is configured through its own parameters. This requires the engine created by the
     * BouncyCastle provider itself: an engine that Netty wraps to negotiate ALPN is configured through the standard
     * {@link SSLParameters}, which only JDK 19 and newer support (see {@link SidecarSslContextFactory#create()}).
     *
     * @param sslEngine the engine to configure
     */
    void customize(SSLEngine sslEngine)
    {
        if (namedGroups.isEmpty() && signatureSchemes.isEmpty())
        {
            return;
        }

        if (sslEngine instanceof BCSSLEngine)
        {
            BCSSLEngine bcEngine = (BCSSLEngine) sslEngine;
            BCSSLParameters parameters = bcEngine.getParameters();
            if (!namedGroups.isEmpty())
            {
                parameters.setNamedGroups(namedGroups.toArray(new String[0]));
            }
            if (!signatureSchemes.isEmpty())
            {
                parameters.setSignatureSchemes(signatureSchemes.toArray(new String[0]));
            }
            bcEngine.setParameters(parameters);
            return;
        }

        SSLParameters parameters = sslEngine.getSSLParameters();
        if (!namedGroups.isEmpty())
        {
            invoke(requireMethod(SET_NAMED_GROUPS, "ssl.named_groups", "20"), parameters, namedGroups);
        }
        if (!signatureSchemes.isEmpty())
        {
            invoke(requireMethod(SET_SIGNATURE_SCHEMES, "ssl.signature_schemes", "19"), parameters, signatureSchemes);
        }
        sslEngine.setSSLParameters(parameters);
    }

    @Override
    public String toString()
    {
        return "TlsEngineSettings{" +
               "engine=" + engine +
               ", jsseProvider=" + (jsseProvider != null ? jsseProvider.getName() : "default") +
               ", namedGroups=" + namedGroups +
               ", signatureSchemes=" + signatureSchemes +
               '}';
    }

    /**
     * Fails fast at startup, instead of at the first handshake, when the JDK default provider cannot apply the
     * configured groups or signature schemes. Providers other than BouncyCastle are configured through the
     * standard {@link SSLParameters} methods.
     */
    private void validateJdkEngine()
    {
        if (isBouncyCastleJsse())
        {
            return;
        }
        if (!namedGroups.isEmpty())
        {
            requireMethod(SET_NAMED_GROUPS, "ssl.named_groups", "20");
        }
        if (!signatureSchemes.isEmpty())
        {
            requireMethod(SET_SIGNATURE_SCHEMES, "ssl.signature_schemes", "19");
        }
    }

    /**
     * Returns an in-memory copy of the store whose certificates and private keys are decoded by the BouncyCastle
     * provider.
     *
     * <p>The JDK certificate factory caches the certificates it parses. A post-quantum certificate parsed before
     * the BouncyCastle provider was registered keeps an opaque public key, whose algorithm is reported as an
     * object identifier, and the BouncyCastle key managers would never select it. Parsing the certificates with
     * BouncyCastle makes key selection independent of when the provider was registered.
     *
     * <p>A JDK with native ML-DSA support (JDK 24, and updates of older JDKs that include the backport) decodes
     * the ML-DSA keys of a PKCS12 store into its own key class, which the BouncyCastle TLS engine cannot sign
     * with. The private keys are therefore decoded again by BouncyCastle, into a BouncyCastle PKCS12 store, which
     * keeps the key objects it is given instead of decoding them again with the first installed provider.
     *
     * <p>A trust store copy only holds certificate entries. Like the JDK trust managers, it trusts the certificate
     * of every key entry, without reading the private key, whose password is not known.
     *
     * @param store      the store to copy
     * @param password   the password of the key entries, or {@code null} for a trust store
     * @param trustStore {@code true} to copy the store as a trust store
     * @return the copy of the store
     * @throws Exception when the store cannot be read or copied
     */
    private static KeyStore withBouncyCastleCertificates(KeyStore store,
                                                         @Nullable char[] password,
                                                         boolean trustStore) throws Exception
    {
        Provider bouncyCastle = SecurityProviders.resolve(SecurityProviders.BOUNCY_CASTLE);
        CertificateFactory certificateFactory = CertificateFactory.getInstance("X.509", bouncyCastle);
        KeyStore copy = KeyStore.getInstance("PKCS12", bouncyCastle);
        copy.load(null, null);
        for (String alias : Collections.list(store.aliases()))
        {
            if (trustStore)
            {
                Certificate certificate = store.getCertificate(alias);
                if (certificate != null)
                {
                    copy.setCertificateEntry(alias, reparse(certificateFactory, certificate));
                }
            }
            else if (store.isKeyEntry(alias))
            {
                Certificate[] chain = store.getCertificateChain(alias);
                Key key = store.getKey(alias, password);
                if (chain == null || !(key instanceof PrivateKey))
                {
                    // Not a private key with its certificate chain, so it cannot be used for TLS
                    continue;
                }
                Certificate[] parsed = new Certificate[chain.length];
                for (int i = 0; i < chain.length; i++)
                {
                    parsed[i] = reparse(certificateFactory, chain[i]);
                }
                copy.setKeyEntry(alias, toBouncyCastleKey((PrivateKey) key, bouncyCastle), password, parsed);
            }
            else if (store.isCertificateEntry(alias))
            {
                copy.setCertificateEntry(alias, reparse(certificateFactory, store.getCertificate(alias)));
            }
        }
        return copy;
    }

    private static Certificate reparse(CertificateFactory certificateFactory, Certificate certificate) throws Exception
    {
        return certificateFactory.generateCertificate(new ByteArrayInputStream(certificate.getEncoded()));
    }

    /**
     * Decodes the private key with the BouncyCastle key factory of its algorithm. A key that BouncyCastle cannot
     * decode is returned unchanged.
     *
     * @param key          the private key
     * @param bouncyCastle the BouncyCastle provider
     * @return the BouncyCastle private key, or {@code key} when BouncyCastle cannot decode it
     */
    private static PrivateKey toBouncyCastleKey(PrivateKey key, Provider bouncyCastle)
    {
        byte[] encoded = key.getEncoded();
        if (encoded == null || !"PKCS#8".equalsIgnoreCase(key.getFormat()))
        {
            return key;
        }
        try
        {
            // The object identifier selects the key factory, whatever name the decoding provider gave the algorithm
            String algorithm = PrivateKeyInfo.getInstance(encoded).getPrivateKeyAlgorithm().getAlgorithm().getId();
            return KeyFactory.getInstance(algorithm, bouncyCastle).generatePrivate(new PKCS8EncodedKeySpec(encoded));
        }
        catch (GeneralSecurityException | IllegalArgumentException e)
        {
            LOGGER.debug("BouncyCastle cannot decode the {} private key, using the key unchanged", key.getAlgorithm(), e);
            return key;
        }
    }

    private static Method requireMethod(@Nullable Method method, String option, String minimumJdk)
    {
        if (method == null)
        {
            throw new ConfigurationException(option + " requires the OpenSSL engine, ssl.jsse_provider set to " +
                                             SecurityProviders.BOUNCY_CASTLE_JSSE + ", or JDK " + minimumJdk +
                                             " or newer for the JDK engine");
        }
        return method;
    }

    private static void invoke(Method method, SSLParameters parameters, List<String> values)
    {
        try
        {
            method.invoke(parameters, (Object) values.toArray(new String[0]));
        }
        catch (ReflectiveOperationException e)
        {
            throw new IllegalStateException("Unable to invoke SSLParameters#" + method.getName(), e);
        }
    }

    @Nullable
    private static Method findSslParametersMethod(String name)
    {
        try
        {
            return SSLParameters.class.getMethod(name, String[].class);
        }
        catch (NoSuchMethodException e)
        {
            return null;
        }
    }

    private static List<String> nullToEmpty(@Nullable List<String> values)
    {
        return values == null ? Collections.emptyList() : values;
    }
}
