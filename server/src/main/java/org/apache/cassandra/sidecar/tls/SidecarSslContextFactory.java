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

import java.security.GeneralSecurityException;
import java.security.Provider;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLSessionContext;
import javax.net.ssl.TrustManagerFactory;

import io.netty.handler.ssl.ApplicationProtocolConfig;
import io.netty.handler.ssl.ClientAuth;
import io.netty.handler.ssl.OpenSsl;
import io.netty.handler.ssl.OpenSslServerSessionContext;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.vertx.core.spi.tls.DefaultSslContextFactory;
import io.vertx.core.spi.tls.SslContextFactory;
import org.apache.cassandra.sidecar.exceptions.ConfigurationException;
import org.jetbrains.annotations.Nullable;

/**
 * A Vert.x {@link SslContextFactory} that builds the Netty {@link SslContext} following
 * {@link TlsEngineSettings}: it selects the JSSE provider, applies the OpenSSL key exchange groups, and enables
 * the configured groups and signature schemes on every JDK engine.
 *
 * <p>It mirrors {@link DefaultSslContextFactory}, which cannot be extended to set these options. When no cipher
 * suites are configured for the JDK engine, both default to the cipher suites that the JSSE provider enables by
 * default. This factory uses the configured JSSE provider for that, since it may not recognize the cipher suite
 * names of the JVM default provider.
 */
public class SidecarSslContextFactory implements SslContextFactory
{
    private static final Map<String, List<String>> DEFAULT_JDK_CIPHER_SUITES = new ConcurrentHashMap<>();

    private final TlsEngineSettings settings;
    private final boolean sessionCacheEnabled;
    private Set<String> enabledCipherSuites;
    private List<String> applicationProtocols;
    private boolean useAlpn;
    private ClientAuth clientAuth;
    private boolean forClient;
    private KeyManagerFactory keyManagerFactory;
    private TrustManagerFactory trustManagerFactory;

    public SidecarSslContextFactory(TlsEngineSettings settings, boolean sessionCacheEnabled)
    {
        this.settings = settings;
        this.sessionCacheEnabled = sessionCacheEnabled;
    }

    @Override
    public SslContextFactory useAlpn(boolean useAlpn)
    {
        this.useAlpn = useAlpn;
        return this;
    }

    @Override
    public SslContextFactory clientAuth(ClientAuth clientAuth)
    {
        this.clientAuth = clientAuth;
        return this;
    }

    @Override
    public SslContextFactory forClient(boolean forClient)
    {
        this.forClient = forClient;
        return this;
    }

    @Override
    public SslContextFactory keyMananagerFactory(KeyManagerFactory kmf)
    {
        this.keyManagerFactory = kmf;
        return this;
    }

    @Override
    public SslContextFactory trustManagerFactory(TrustManagerFactory tmf)
    {
        this.trustManagerFactory = tmf;
        return this;
    }

    @Override
    public SslContextFactory enabledCipherSuites(Set<String> enabledCipherSuites)
    {
        this.enabledCipherSuites = enabledCipherSuites;
        return this;
    }

    @Override
    public SslContextFactory applicationProtocols(List<String> applicationProtocols)
    {
        this.applicationProtocols = applicationProtocols;
        return this;
    }

    @Override
    public SslContext create() throws SSLException
    {
        SslContextBuilder builder;
        if (forClient)
        {
            builder = SslContextBuilder.forClient();
            if (keyManagerFactory != null)
            {
                builder.keyManager(keyManagerFactory);
            }
        }
        else
        {
            builder = SslContextBuilder.forServer(keyManagerFactory);
        }

        settings.configure(builder);
        boolean openSsl = settings.engine() == TlsEngineSettings.Engine.OPENSSL;

        if (enabledCipherSuites != null && !enabledCipherSuites.isEmpty())
        {
            builder.ciphers(enabledCipherSuites);
        }
        else if (openSsl)
        {
            builder.ciphers(OpenSsl.availableOpenSslCipherSuites());
        }
        else
        {
            builder.ciphers(defaultJdkCipherSuites(settings.jsseProvider()));
        }

        if (trustManagerFactory != null)
        {
            builder.trustManager(trustManagerFactory);
        }

        if (useAlpn && applicationProtocols != null && !applicationProtocols.isEmpty())
        {
            // Netty wraps the engines to negotiate ALPN, which hides the BouncyCastle engine parameters that
            // TlsEngineSettings uses to enable the groups and signature schemes. Fail instead of ignoring them.
            if (settings.customizesJdkEngines() && settings.isBouncyCastleJsse())
            {
                throw new ConfigurationException("ALPN is not supported with ssl.named_groups or " +
                                                 "ssl.signature_schemes for the " +
                                                 SecurityProviders.BOUNCY_CASTLE_JSSE + " JSSE provider");
            }
            builder.applicationProtocolConfig(applicationProtocolConfig(openSsl));
        }

        if (clientAuth != null)
        {
            builder.clientAuth(clientAuth);
        }

        SslContext context = builder.build();
        SSLSessionContext sessionContext = context.sessionContext();
        if (!forClient && sessionContext instanceof OpenSslServerSessionContext)
        {
            ((OpenSslServerSessionContext) sessionContext).setSessionCacheEnabled(sessionCacheEnabled);
        }
        return settings.wrap(context);
    }

    /**
     * @param provider the JSSE provider, or {@code null} for the JVM default provider
     * @return the cipher suites that the provider enables by default
     * @throws SSLException when the provider cannot create an engine
     */
    static List<String> defaultJdkCipherSuites(@Nullable Provider provider) throws SSLException
    {
        String key = provider != null ? provider.getName() : "";
        List<String> cipherSuites = DEFAULT_JDK_CIPHER_SUITES.get(key);
        if (cipherSuites != null)
        {
            return cipherSuites;
        }
        try
        {
            SSLContext context = provider != null ? SSLContext.getInstance("TLS", provider) : SSLContext.getInstance("TLS");
            context.init(null, null, null);
            SSLEngine engine = context.createSSLEngine();
            cipherSuites = Collections.unmodifiableList(Arrays.asList(engine.getEnabledCipherSuites()));
        }
        catch (GeneralSecurityException e)
        {
            throw new SSLException("Unable to determine the default cipher suites of the JSSE provider " + key, e);
        }
        List<String> existing = DEFAULT_JDK_CIPHER_SUITES.putIfAbsent(key, cipherSuites);
        return existing != null ? existing : cipherSuites;
    }

    private ApplicationProtocolConfig applicationProtocolConfig(boolean openSsl)
    {
        // Same behaviors as DefaultSslContextFactory: OpenSSL does not support the fatal alert behaviors
        ApplicationProtocolConfig.SelectorFailureBehavior selectorBehavior
        = openSsl ? ApplicationProtocolConfig.SelectorFailureBehavior.NO_ADVERTISE
                  : ApplicationProtocolConfig.SelectorFailureBehavior.FATAL_ALERT;
        ApplicationProtocolConfig.SelectedListenerFailureBehavior listenerBehavior
        = openSsl ? ApplicationProtocolConfig.SelectedListenerFailureBehavior.ACCEPT
                  : ApplicationProtocolConfig.SelectedListenerFailureBehavior.FATAL_ALERT;
        return new ApplicationProtocolConfig(ApplicationProtocolConfig.Protocol.ALPN,
                                             selectorBehavior,
                                             listenerBehavior,
                                             applicationProtocols);
    }
}
