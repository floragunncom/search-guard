/*
 * Copyright 2022 floragunn GmbH
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */

package com.floragunn.searchguard;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

import java.time.Duration;
import java.util.Collections;

import org.elasticsearch.cluster.service.ClusterService;
import org.junit.ClassRule;
import org.junit.Test;

import com.floragunn.fluent.collections.ImmutableSet;
import com.floragunn.searchguard.test.helper.cluster.LocalCluster;
import com.floragunn.searchsupport.junit.AsyncAssert;
import com.floragunn.searchguard.authz.EsqlSupport;

public class SearchGuardCapabilitiesIntTest {

    @ClassRule
    public static LocalCluster.Embedded cluster = new LocalCluster.Builder().sslEnabled().embedded().build();
    
    @Test
    public void basicTest() {
        ClusterService clusterService = cluster.getInjectable(ClusterService.class);
        
        SearchGuardCapabilities capabilities = new SearchGuardCapabilities(Collections.emptyList(), ImmutableSet.of(EsqlSupport.DATA_NODE_AUTHZ_CAPABILITY), clusterService,
                cluster.getInternalNodeClient());

        // Capabilities passed by the core are reported even if no module provides capabilities
        assertThat(capabilities.getCapabilities(), hasItem(EsqlSupport.DATA_NODE_AUTHZ_CAPABILITY));

        // This instance has just been created, so it has not retrieved the capabilities of the other nodes of the cluster
        // yet. A capability must not be reported as supported by all nodes as long as the capabilities of a node are
        // unknown, as features which require the support of all nodes would be used too early.
        assertThat(capabilities.hasCapability(EsqlSupport.DATA_NODE_AUTHZ_CAPABILITY), is(false));
        assertThat(capabilities.getNamesOfNodesWithUnknownCapabilities(), not(empty()));
    }

    /**
     * The capabilities of the other nodes are retrieved when they join the cluster. A node which does not answer then
     * must not stay unknown until the next change of the cluster membership, as that would keep features which require
     * the support of all nodes unavailable. The instance created here has missed the join of every other node, which is
     * the same situation; the capabilities must thus be retrieved without any further cluster state change.
     */
    @Test
    public void capabilitiesOfUnknownNodesAreRetrievedAgain() throws Exception {
        ClusterService clusterService = cluster.getInjectable(ClusterService.class);

        SearchGuardCapabilities capabilities = new SearchGuardCapabilities(Collections.emptyList(), ImmutableSet.of(EsqlSupport.DATA_NODE_AUTHZ_CAPABILITY), clusterService,
                cluster.getInternalNodeClient());

        assertThat(capabilities.hasCapability(EsqlSupport.DATA_NODE_AUTHZ_CAPABILITY), is(false));

        AsyncAssert.awaitAssert("The capabilities of all nodes become known", //
                () -> capabilities.hasCapability(EsqlSupport.DATA_NODE_AUTHZ_CAPABILITY), Duration.ofSeconds(10));
    }

    /**
     * Features which require all nodes to support them check the capabilities of the instance which the plugin provides,
     * see SearchGuardFilter and the ES|QL authorization.
     */
    @Test
    public void coreCapabilitiesOfProvidedInstance() {
        SearchGuardCapabilities capabilities = cluster.getInjectable(SearchGuardCapabilities.class);

        assertThat(capabilities.hasCapability(EsqlSupport.DATA_NODE_AUTHZ_CAPABILITY), is(true));
        assertThat(capabilities.getCapabilities(), hasItem(EsqlSupport.DATA_NODE_AUTHZ_CAPABILITY));
    }
}
