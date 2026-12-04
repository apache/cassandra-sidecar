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
import java.util.Objects;
import java.util.function.Function;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.X509KeyManager;

import io.vertx.core.Vertx;
import io.vertx.core.net.KeyCertOptions;
import io.vertx.core.net.KeyStoreOptionsBase;

/**
 * {@link KeyCertOptions} that load the key store with Vert.x, then create the key managers from the configured
 * JSSE provider (see {@link TlsEngineSettings#keyManagerFactory}). Vert.x always uses the JVM default key manager
 * algorithm, whose key managers the BouncyCastle JSSE engine cannot use.
 *
 * <p>Server name indication mappings are not supported, as Sidecar does not enable SNI.
 */
public class ProviderKeyCertOptions implements KeyCertOptions
{
    private final KeyStoreOptionsBase delegate;
    private final TlsEngineSettings settings;
    private final String password;

    public ProviderKeyCertOptions(KeyStoreOptionsBase delegate, TlsEngineSettings settings)
    {
        this.delegate = Objects.requireNonNull(delegate, "delegate must be provided");
        this.settings = Objects.requireNonNull(settings, "settings must be provided");
        this.password = delegate.getPassword();
    }

    @Override
    public KeyCertOptions copy()
    {
        return new ProviderKeyCertOptions(delegate.copy(), settings);
    }

    @Override
    public KeyManagerFactory getKeyManagerFactory(Vertx vertx) throws Exception
    {
        return settings.keyManagerFactory(delegate.loadKeyStore(vertx), password != null ? password.toCharArray() : null);
    }

    @Override
    public Function<String, X509KeyManager> keyManagerMapper(Vertx vertx)
    {
        return serverName -> null;
    }

    @Override
    public Function<String, KeyManagerFactory> keyManagerFactoryMapper(Vertx vertx)
    {
        return serverName -> null;
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        ProviderKeyCertOptions that = (ProviderKeyCertOptions) o;
        return Objects.equals(delegate, that.delegate) && jsseProviderName().equals(that.jsseProviderName());
    }

    @Override
    public int hashCode()
    {
        // The Vert.x key store options override equals but not hashCode, so hash on the store path instead
        return Objects.hash(delegate.getPath(), jsseProviderName());
    }

    private String jsseProviderName()
    {
        Provider provider = settings.jsseProvider();
        return provider != null ? provider.getName() : "";
    }
}
