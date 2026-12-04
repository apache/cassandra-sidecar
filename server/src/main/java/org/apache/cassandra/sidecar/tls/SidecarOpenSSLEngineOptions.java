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

import java.util.Objects;

import io.vertx.core.net.OpenSSLEngineOptions;
import io.vertx.core.spi.tls.SslContextFactory;

/**
 * OpenSSL engine options that build the TLS context with {@link SidecarSslContextFactory}, so the configured
 * key exchange groups are applied. It extends {@link OpenSSLEngineOptions} so that Vert.x keeps treating the
 * engine as the OpenSSL engine.
 */
public class SidecarOpenSSLEngineOptions extends OpenSSLEngineOptions
{
    private final TlsEngineSettings settings;

    public SidecarOpenSSLEngineOptions(TlsEngineSettings settings)
    {
        this.settings = Objects.requireNonNull(settings, "settings must be provided");
    }

    public SidecarOpenSSLEngineOptions(SidecarOpenSSLEngineOptions other)
    {
        super(other);
        this.settings = other.settings;
    }

    /**
     * @return the TLS engine settings applied by these options
     */
    public TlsEngineSettings settings()
    {
        return settings;
    }

    @Override
    public SidecarOpenSSLEngineOptions copy()
    {
        return new SidecarOpenSSLEngineOptions(this);
    }

    @Override
    public SslContextFactory sslContextFactory()
    {
        return new SidecarSslContextFactory(settings, isSessionCacheEnabled());
    }
}
