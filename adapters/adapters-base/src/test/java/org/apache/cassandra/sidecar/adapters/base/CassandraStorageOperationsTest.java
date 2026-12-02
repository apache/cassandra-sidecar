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

package org.apache.cassandra.sidecar.adapters.base;

import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.apache.cassandra.sidecar.adapters.base.jmx.StorageJmxOperations;
import org.apache.cassandra.sidecar.common.server.JmxClient;

import static org.apache.cassandra.sidecar.adapters.base.jmx.StorageJmxOperations.STORAGE_SERVICE_OBJ_NAME;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Tests for {@link CassandraStorageOperations#upgradeSSTables}, pinning the {@code includeAllSSTables}
 * to {@code excludeCurrentVersion} inversion.
 */
class CassandraStorageOperationsTest
{
    private CassandraStorageOperations storageOperations;
    private JmxClient mockJmxClient;
    private StorageJmxOperations mockJmxOperations;

    @BeforeEach
    void setUp()
    {
        mockJmxClient = mock(JmxClient.class);
        mockJmxOperations = mock(StorageJmxOperations.class);
        RingProvider mockRingProvider = mock(RingProvider.class);
        TokenRangeReplicaProvider mockTokenRangeReplicaProvider = mock(TokenRangeReplicaProvider.class);
        storageOperations = new CassandraStorageOperations(mockJmxClient, mockRingProvider, mockTokenRangeReplicaProvider);

        when(mockJmxClient.proxy(StorageJmxOperations.class, STORAGE_SERVICE_OBJ_NAME))
            .thenReturn(mockJmxOperations);
    }

    @Test
    void testIncludeAllSSTablesTrueMapsToExcludeCurrentVersionFalse() throws Exception
    {
        storageOperations.upgradeSSTables("test_ks", true, null, 4, List.of("t1", "t2"));

        verify(mockJmxOperations).upgradeSSTables("test_ks", false, 4, "t1", "t2");
    }

    @Test
    void testIncludeAllSSTablesFalseMapsToExcludeCurrentVersionTrueAndNullTablesBecomeEmptyArray() throws Exception
    {
        storageOperations.upgradeSSTables("test_ks", false, null, 2, null);

        verify(mockJmxOperations).upgradeSSTables("test_ks", true, 2, new String[0]);
    }

    @Test
    void testMaxSSTableTimestampRequiresCassandra41() throws Exception
    {
        assertThatThrownBy(() -> storageOperations.upgradeSSTables("test_ks", false, 1700000000000L, 2, null))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("Cassandra 4.1");

        verifyNoInteractions(mockJmxClient);
    }

    @Test
    void testAbsentMaxSSTableTimestampDoesNotUseTimestampOverload() throws Exception
    {
        storageOperations.upgradeSSTables("test_ks", false, null, 2, null);

        verify(mockJmxOperations).upgradeSSTables("test_ks", true, 2, new String[0]);
        verify(mockJmxOperations, never()).upgradeSSTables(anyString(), anyBoolean(), anyLong(), anyInt(), any(String[].class));
    }
}
