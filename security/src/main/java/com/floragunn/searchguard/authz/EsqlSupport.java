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

/**
 * The ES|QL actions Search Guard needs to know.
 * <p>
 * The top level request (QUERY_ACTION) does not reference the indices a query reads, these are only known to the
 * requests ES|QL sends while planning the query. ES|QL is thus authorized as follows:
 * <ul>
 * <li>ActionRequestIntrospector treats QUERY_REQUEST_CLASS_NAME as a request without indices; PrivilegesEvaluator then
 * requires the privilege for QUERY_ACTION on at least one index pattern.
 * <li>The planning requests indices:data/read/esql/resolve_views, indices:data/read/esql/resolve_fields (which also
 * resolves the lookup indices of LOOKUP JOIN) and indices:data/read/esql/search_shards are TransportActions;
 * SearchGuardFilter checks them like any other action. Field resolution and shard search reduce wildcards to the
 * authorized indices and deny forbidden ones; they determine which shards are read.
 * <li>The requests which then read the shards (indices:data/read/esql/data, indices:data/read/esql/lookup_from_index
 * and, on remote clusters, indices:data/read/esql/cluster) are plain transport requests. They are not checked again,
 * as they only read what planning has determined. DLS, FLS and field masking are applied by the DLS/FLS reader on
 * the data nodes, based on the user which these requests carry.
 * <li>ENRICH is refused, see RESOLVE_POLICY_ACTION.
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
     * Resolves the enrich policies referenced by ENRICH. It is the only request of the ENRICH flow which runs in the
     * context of the user: Elasticsearch reads the .enrich-* indices as internal user, so neither the privileges on the
     * source indices of a policy nor their DLS/FLS would apply. SearchGuardInterceptor therefore refuses to send this
     * request, which makes ENRICH unavailable. It is a plain transport request and never passes SearchGuardFilter.
     */
    public static final String RESOLVE_POLICY_ACTION = "cluster:monitor/xpack/enrich/esql/resolve_policy";
}
