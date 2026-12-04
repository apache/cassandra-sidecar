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

import java.security.Provider;
import java.security.Security;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.sidecar.config.KeyStoreConfiguration;
import org.apache.cassandra.sidecar.exceptions.ConfigurationException;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.jsse.provider.BouncyCastleJsseProvider;
import org.jetbrains.annotations.Nullable;

/**
 * Resolves the security providers named in the SSL configuration.
 *
 * <p>The BouncyCastle providers ship with Sidecar but are never registered unless the configuration asks for
 * them. When they are registered, they are appended at the lowest priority, so algorithm lookups that the JDK
 * providers already satisfy keep resolving to the JDK providers. They only fill in algorithms the JDK lacks,
 * such as ML-DSA key factories and signatures on JDK 11 and 17.
 */
public final class SecurityProviders
{
    private static final Logger LOGGER = LoggerFactory.getLogger(SecurityProviders.class);

    /**
     * Name of the BouncyCastle JCA provider
     */
    public static final String BOUNCY_CASTLE = BouncyCastleProvider.PROVIDER_NAME;

    /**
     * Name of the BouncyCastle JSSE provider
     */
    public static final String BOUNCY_CASTLE_JSSE = "BCJSSE";

    /**
     * Key store type that is only available from the BouncyCastle provider
     */
    public static final String BCFKS = "BCFKS";

    private SecurityProviders()
    {
        throw new UnsupportedOperationException("Utility class");
    }

    /**
     * Returns the installed security provider with the given {@code name}. The BouncyCastle providers
     * ({@value #BOUNCY_CASTLE} and {@value #BOUNCY_CASTLE_JSSE}) are registered first if they are not installed.
     *
     * @param name the name of the provider
     * @return the installed provider
     * @throws ConfigurationException when no provider with the given name is installed
     */
    public static synchronized Provider resolve(String name)
    {
        Provider provider = Security.getProvider(name);
        if (provider != null)
        {
            return provider;
        }

        if (BOUNCY_CASTLE.equals(name))
        {
            return install(new BouncyCastleProvider());
        }

        if (BOUNCY_CASTLE_JSSE.equals(name))
        {
            // The JSSE provider performs its cryptography through the BouncyCastle JCA provider, which also has to
            // be installed so the JDK key stores can decode ML-DSA keys and verify ML-DSA certificate chains
            Provider bouncyCastle = resolve(BOUNCY_CASTLE);
            return install(new BouncyCastleJsseProvider(bouncyCastle));
        }

        throw new ConfigurationException("Security provider '" + name + "' is not installed. Supported providers " +
                                         "that are installed on demand: " + BOUNCY_CASTLE + ", " + BOUNCY_CASTLE_JSSE);
    }

    /**
     * Installs the providers needed to load the store described by {@code configuration}: its configured
     * provider, or the BouncyCastle provider for the {@value #BCFKS} store type.
     *
     * @param configuration the key store or trust store configuration, may be {@code null}
     */
    public static void ensureInstalledFor(@Nullable KeyStoreConfiguration configuration)
    {
        if (configuration == null)
        {
            return;
        }

        if (configuration.provider() != null)
        {
            resolve(configuration.provider());
        }
        else if (BCFKS.equalsIgnoreCase(configuration.type()))
        {
            resolve(BOUNCY_CASTLE);
        }
    }

    private static Provider install(Provider provider)
    {
        Security.addProvider(provider);
        LOGGER.info("Registered security provider name={} version={}", provider.getName(), provider.getVersionStr());
        return provider;
    }
}
