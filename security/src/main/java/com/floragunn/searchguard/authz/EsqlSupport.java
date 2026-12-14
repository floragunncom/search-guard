/*
 * Copyright 2026 floragunn GmbH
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

package com.floragunn.searchguard.authz;

import com.floragunn.fluent.collections.ImmutableSet;
import com.floragunn.searchsupport.StaticSettings;

/**
 * The ES|QL support of Search Guard: the ES|QL actions Search Guard needs to know, the capability which marks a node as
 * authorizing ES|QL, and the setting which disables ES|QL.
 * <p>
 * The top level request (QUERY_ACTION) does not reference the indices a query reads, these are only known to the
 * requests ES|QL sends while executing the query. ES|QL is thus authorized in several places:
 * <ul>
 * <li>SearchGuardFilter refuses QUERY_ACTION unless all nodes of the cluster report DATA_NODE_AUTHZ_CAPABILITY.
 * <li>ActionRequestIntrospector treats QUERY_REQUEST_CLASS_NAME as a request without indices; PrivilegesEvaluator then
 * requires the privilege for QUERY_ACTION on at least one index pattern.
 * <li>The sub-requests indices:data/read/esql/resolve_views, indices:data/read/esql/resolve_fields and
 * indices:data/read/esql/search_shards are TransportActions; SearchGuardFilter checks them like any other action. The
 * latter two determine which shards are read.
 * <li>SearchGuardRequestHandler checks TRANSPORT_LEVEL_AUTHORIZED_ACTIONS on the receiving node.
 * <li>CapabilityGuardedRequest wraps CLUSTER_ACTION when it is sent to a remote cluster, so that it is only executed by
 * remote clusters which report DATA_NODE_AUTHZ_CAPABILITY.
 * </ul>
 */
public class EsqlSupport {

    /**
     * The top level action of ES|QL queries.
     */
    public static final String QUERY_ACTION = "indices:data/read/esql";

    /**
     * The request of QUERY_ACTION. It is referenced by name because the ES|QL plugin is not a compile time dependency.
     */
    public static final String QUERY_REQUEST_CLASS_NAME = "org.elasticsearch.xpack.esql.action.EsqlQueryRequest";

    /**
     * Received by a remote cluster for the remote part of a cross cluster query.
     */
    public static final String CLUSTER_ACTION = "indices:data/read/esql/cluster";

    /**
     * Actions which are handled by plain transport request handlers instead of TransportActions. Such requests never pass
     * SearchGuardFilter (which is an ActionFilter), so SearchGuardRequestHandler evaluates privileges on the receiving
     * node.
     *
     * ES|QL sends the shard-level data requests this way. The top-level indices:data/read/esql request does not know
     * which indices it is going to read (the query might reference views), thus the requests which actually read the
     * shards are the ones which have to be authorized:
     *
     * - indices:data/read/esql/data: Reads the shards of the referenced indices on the data nodes.
     * - indices:data/read/esql/cluster: Received by a remote cluster for the remote part of a cross cluster query. The remote
     *   cluster then sends indices:data/read/esql/data requests to its own data nodes, which are checked as well.
     * - indices:data/read/esql/lookup_from_index: Reads the lookup index of a LOOKUP JOIN on the node holding its shard.
     * - cluster:monitor/xpack/enrich/esql/resolve_policy: Resolves the enrich policies referenced by ENRICH. This is the only
     *   request of the ENRICH flow which is executed in the context of the user; the actual lookup in the .enrich-* indices
     *   is executed by Elasticsearch as internal user (like with X-Pack security, which requires the monitor_enrich cluster
     *   privilege for the policy resolution).
     *
     * What this check can and cannot do: a data node request carries the <b>original index expression of the query</b>
     * (for instance index_*), not the concrete indices it reads. Its shard list was determined by the coordinating node
     * and Elasticsearch does not derive the shards from indices() again; replacing the indices of such a request only
     * rewrites the expression, not what is read. Reducing the indices to the authorized ones - which the privileges
     * evaluation does for a partially authorized wildcard, as it does for any read action - therefore has no effect on
     * these requests. In consequence, this check reliably denies requests which the user may not run at all and requests
     * which name their indices explicitly, while for a partially authorized wildcard it passes the request on. The
     * restriction of a wildcard query to the authorized indices is done by the coordinating node, whose
     * indices:data/read/esql/resolve_fields and indices:data/read/esql/search_shards requests are TransportActions and
     * are thus checked by SearchGuardFilter; only those determine the shard list. A role which grants those actions on
     * more indices than indices:data/read/esql/data consequently reads the data of the indices it was not granted
     * indices:data/read/esql/data for. Roles which grant the ES|QL actions uniformly - which all built-in action groups
     * do - are not affected. X-Pack has the same structure: its index resolution replaces a wildcard with the authorized
     * names on the coordinating node, and the data node request is not checked again.
     * See EsqlMultiNodeAuthorizationIntTest.queryIndexPattern_dataNodeCheckDoesNotRestrictShards, which pins this
     * behaviour.
     */
    public static final ImmutableSet<String> TRANSPORT_LEVEL_AUTHORIZED_ACTIONS = ImmutableSet.of("indices:data/read/esql/data", CLUSTER_ACTION,
            "indices:data/read/esql/lookup_from_index", "cluster:monitor/xpack/enrich/esql/resolve_policy");

    /**
     * Reported by nodes which authorize the requests ES|QL sends while executing a query. Nodes of an older version do not
     * do that, thus ES|QL must be refused while such nodes are part of the cluster.
     * <p>
     * Not reported if ES|QL is disabled with ENABLED. Then, all nodes of the cluster refuse ES|QL, and so does the remote
     * part of cross cluster queries coordinated by upgraded clusters. Clusters running an older version of Search Guard
     * send the remote part without CapabilityGuardedRequest; such requests are still executed (and authorized), as they do
     * not check the capability.
     */
    public static final String DATA_NODE_AUTHZ_CAPABILITY = "esql_data_node_authz";

    public static final StaticSettings.Attribute<Boolean> ENABLED = //
            StaticSettings.Attribute.define("searchguard.esql.enabled").withDefault(true).asBoolean();

    public static final StaticSettings.AttributeSet STATIC_SETTINGS = StaticSettings.AttributeSet.of(ENABLED);

    private final boolean enabled;

    public EsqlSupport(StaticSettings settings) {
        this.enabled = settings.get(ENABLED);
    }

    /**
     * The capabilities this node reports for ES|QL, see SearchGuardCapabilities.
     */
    public ImmutableSet<String> getCapabilities() {
        return enabled ? ImmutableSet.of(DATA_NODE_AUTHZ_CAPABILITY) : ImmutableSet.empty();
    }
}
