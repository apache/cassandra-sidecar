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

package org.apache.cassandra.sidecar.adapters.base.data;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link ReplicationScope}
 */
class ReplicationScopeTest
{
    @Test
    void replicaCountsAreParsedWithAndWithoutWitnesses()
    {
        ReplicationScope.ReplicaCounts withWitness = ReplicationScope.ReplicaCounts.parse("3/1", "scope");
        assertThat(withWitness.allReplicas).isEqualTo(3);
        assertThat(withWitness.witnesses).isEqualTo(1);
        ReplicationScope.ReplicaCounts withoutWitness = ReplicationScope.ReplicaCounts.parse("3", "scope");
        assertThat(withoutWitness.allReplicas).isEqualTo(3);
        assertThat(withoutWitness.witnesses).isZero();
    }

    @Test
    void expectedWitnessesShrinkWithTheReplicasThatCouldNotBePlaced()
    {
        ReplicationScope.ReplicaCounts counts = ReplicationScope.ReplicaCounts.parse("3/2", "scope");
        assertThat(counts.expectedWitnesses(3)).isEqualTo(2);
        assertThat(counts.expectedWitnesses(2)).isEqualTo(1);
        assertThat(counts.expectedWitnesses(1)).isZero();
        // more replicas than the replication factor, which only the write placement has, does not add witnesses
        assertThat(counts.expectedWitnesses(4)).isEqualTo(2);
    }

    @Test
    void scopesCassandraReportsAreParsed()
    {
        ReplicationScope.parse("base(ReplicationParams{class=org.apache.cassandra.locator.NetworkTopologyStrategy, dc1=3/1, dc2=3})");
        ReplicationScope.parse("base(ReplicationParams{class=org.apache.cassandra.locator.SimpleStrategy, replication_factor=3/1})");
        // the system keyspaces, which never have witnesses
        ReplicationScope.parse("base(ReplicationParams{class=org.apache.cassandra.locator.LocalStrategy})");
    }

    @Test
    void unrecognizedScopesAreRejected()
    {
        assertThatThrownBy(() -> ReplicationScope.parse("ReplicationParams{class=SimpleStrategy, replication_factor=3}"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Unrecognized replication_scope");
        assertThatThrownBy(() -> ReplicationScope.parse("base(ReplicationParams{replication_factor=3})"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("No replication class");
        assertThatThrownBy(() -> ReplicationScope.parse("base(ReplicationParams{class=org.apache.cassandra.locator.SimpleStrategy})"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("No replication_factor");
        assertThatThrownBy(() -> ReplicationScope.parse("base(ReplicationParams{class=org.apache.cassandra.locator.NetworkTopologyStrategy, dc1=three})"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Unrecognized replica count 'three'");
    }
}
