/*
 * Copyright 2022-2024 floragunn GmbH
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

package com.floragunn.searchguard.authz.actions;

import static com.floragunn.searchsupport.reflection.ReflectiveAttributeAccessors.objectAttr;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.TemporalAmount;
import java.time.temporal.TemporalUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.admin.cluster.snapshots.restore.RestoreSnapshotRequest;
import org.elasticsearch.action.admin.indices.alias.IndicesAliasesRequest;
import org.elasticsearch.action.admin.indices.alias.IndicesAliasesRequest.AliasActions;
import org.elasticsearch.action.admin.indices.create.CreateIndexRequest;
import org.elasticsearch.action.bulk.BulkShardRequest;
import org.elasticsearch.common.logging.LogConfigurator;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.ActionPlugin.ActionHandler;

import com.floragunn.fluent.collections.ImmutableList;
import com.floragunn.fluent.collections.ImmutableMap;
import com.floragunn.fluent.collections.ImmutableSet;
import com.floragunn.searchguard.SearchGuardModulesRegistry;
import com.floragunn.searchguard.action.configupdate.ConfigUpdateAction;
import com.floragunn.searchguard.action.whoami.WhoAmIAction;
import com.floragunn.searchguard.authc.LoginPrivileges;
import com.floragunn.searchguard.authc.internal_users_db.InternalUsersConfigApi;
import com.floragunn.searchguard.authc.session.GetActivatedFrontendConfigAction;
import com.floragunn.searchguard.authc.session.backend.SessionApi;
import com.floragunn.searchguard.authz.ActionAuthorization.AliasDataStreamHandling;
import com.floragunn.searchguard.authz.actions.Action.Scope;
import com.floragunn.searchguard.authz.actions.Action.WellKnownAction;
import com.floragunn.searchguard.authz.actions.Action.WellKnownAction.AdditionalPrivileges;
import com.floragunn.searchguard.authz.actions.Action.WellKnownAction.NewResource;
import com.floragunn.searchguard.authz.actions.Action.WellKnownAction.RequestPropertyModifier;
import com.floragunn.searchguard.authz.actions.Action.WellKnownAction.Resource;
import com.floragunn.searchguard.configuration.api.BulkConfigApi;
import com.floragunn.searchguard.configuration.variables.ConfigVarApi;
import com.floragunn.searchguard.configuration.variables.ConfigVarRefreshAction;
import com.floragunn.searchguard.modules.api.GetComponentStateAction;

import com.floragunn.searchsupport.meta.Meta;
import com.floragunn.searchsupport.reflection.ReflectiveAttributeAccessors;
import com.floragunn.searchsupport.xcontent.AttributeValueFromXContent;
import com.floragunn.searchsupport.xcontent.XContentObjectConverter;

import static com.floragunn.searchguard.authz.actions.Action.AdditionalDimension.*;

public class Actions {

    private static final Logger log = LogManager.getLogger(Actions.class);

    public static final String ASYNC_SEARCH_RESOURCE_TYPE = "async_search";
    public static final String TRANSFORM_RESOURCE_TYPE = "transform";

    public static final String FAILURE_STORE_PERMISSION = "special:failure_store";

    /**
     * The top level action of ES|QL queries. Known by name, as this request does not reference the indices it reads, see
     * ActionRequestIntrospector and SearchGuardFilter.
     */
    public static final String ESQL_QUERY_ACTION = "indices:data/read/esql";

    private final ImmutableMap<String, Action> actionMap;
    private final ImmutableSet<WellKnownAction<?, ?, ?>> indexLikeActions;
    private final ImmutableSet<WellKnownAction<?, ?, ?>> indexLikeActionsPerformanceCritical;
    private final ImmutableSet<WellKnownAction<?, ?, ?>> clusterActions;
    private final ImmutableSet<WellKnownAction<?, ?, ?>> tenantActions;
    private final ImmutableSet<WellKnownAction<?, ?, ?>> openActions;
    private final ImmutableSet<WellKnownAction<?, ?, ?>> allActions;

    private Builder builder = new Builder();

    public Actions(SearchGuardModulesRegistry modulesRegistry) {


        indexLike(FAILURE_STORE_PERMISSION);
        // We define here "well-known" actions. 
        //
        // Having well-known actions allows us to pre-cache a hash table of allowed actions for roles,
        // which can significantly improve performance of privilege checks.
        //
        // Additionally, extended settings are applied for some actions, such as additionally needed privileges.
        
        indexLike("indices:data/write/index").performanceCritical().aliasesResolveToWriteTarget();
        indexLike("indices:data/read/get").performanceCritical();
        indexLike("indices:data/read/tv").performanceCritical();
        indexLike("indices:data/write/delete").performanceCritical();
        indexLike("indices:data/write/update").performanceCritical();
        indexLike("indices:data/read/search").performanceCritical();
        indexLike("indices:data/read/explain").performanceCritical();
        indexLike("indices:admin/resolve/index").performanceCritical();
        indexLike("indices:admin/resolve/cluster").performanceCritical();

        indexLike("cluster:admin/transform/put")
            .createsResource(TRANSFORM_RESOURCE_TYPE, (ActionRequest request, ActionResponse response) -> objectAttr("id").apply(objectAttr("config").apply(request)), (actionRequest, actionResponse) -> null);
        cluster("cluster:admin/transform/start").uses(new Resource(TRANSFORM_RESOURCE_TYPE, objectAttr("id")).ownerCheckBypassPermission("indices:searchguard:transform/_all_owners"));
        cluster("cluster:admin/transform/stop").uses(new Resource(TRANSFORM_RESOURCE_TYPE, objectAttr("id")).ownerCheckBypassPermission("indices:searchguard:transform/_all_owners"));
        cluster("cluster:admin/transform/delete").deletes(new Resource(TRANSFORM_RESOURCE_TYPE, objectAttr("id")).ownerCheckBypassPermission("indices:searchguard:transform/_all_owners"));
        cluster("cluster:monitor/transform/get").uses(new Resource(TRANSFORM_RESOURCE_TYPE, objectAttr("resourceId")).ownerCheckBypassPermission("indices:searchguard:transform/_all_owners"));
        cluster("cluster:admin/transform/reset").uses(new Resource(TRANSFORM_RESOURCE_TYPE, objectAttr("id")).ownerCheckBypassPermission("indices:searchguard:transform/_all_owners"));
        cluster("cluster:admin/transform/update").uses(new Resource(TRANSFORM_RESOURCE_TYPE, objectAttr("id")).ownerCheckBypassPermission("indices:searchguard:transform/_all_owners"));
        cluster("cluster:monitor/transform/stats/get").uses(new Resource(TRANSFORM_RESOURCE_TYPE, objectAttr("id")).ownerCheckBypassPermission("indices:searchguard:transform/_all_owners"));
        cluster("cluster:admin/transform/schedule_now").uses(new Resource(TRANSFORM_RESOURCE_TYPE, objectAttr("id")).ownerCheckBypassPermission("indices:searchguard:transform/_all_owners"));
        indexLike("cluster:admin/transform/preview");

        index("indices:data/write/update/byquery").performanceCritical();;
        index("indices:data/write/delete/byquery").performanceCritical();;

        index("indices:data/write/bulk[s]")//
                .performanceCritical()//
                .requestType(BulkShardRequest.class)//
                .requestItemsA(BulkShardRequest::items, (item) -> item.request().opType())
                .requiresAdditionalPrivilegesForItemType(DocWriteRequest.OpType.DELETE, "indices:data/write/delete")
                .requiresAdditionalPrivilegesForItemType(DocWriteRequest.OpType.INDEX, "indices:data/write/index")
                .requiresAdditionalPrivilegesForItemType(DocWriteRequest.OpType.CREATE, "indices:data/write/index")
                .requiresAdditionalPrivilegesForItemType(DocWriteRequest.OpType.UPDATE, "indices:data/write/index");

        index("indices:admin/shards/search_shards") //
                .performanceCritical().requiresAdditionalPrivileges(always(), "indices:data/read/search");
        index("indices:admin/search/search_shards") //
                .performanceCritical().requiresAdditionalPrivileges(always(), "indices:data/read/search");

        indexLike("indices:data/read/mget[shard]").performanceCritical();

        indexLike("indices:data/read/open_point_in_time").performanceCritical();
        cluster("indices:data/read/close_point_in_time");

        cluster("indices:data/read/mget");
        cluster("indices:data/write/bulk");
        cluster("indices:data/read/scroll");
        cluster("indices:data/read/msearch");
        cluster("indices:data/read/mtv");

        cluster("indices:data/read/search/template");
        cluster("indices:data/read/msearch/template");

        indexLike("indices:monitor/stats");
        indexLike("indices:monitor/segments");
        indexLike("indices:monitor/shard_stores");
        indexLike("indices:admin/create") //
                .performanceCritical() //
                .requestType(CreateIndexRequest.class)//
                .requiresAdditionalPrivileges(ifNotEmpty(CreateIndexRequest::aliases), "indices:admin/aliases").additionalDimensions(MANAGE_ALIASES);

        index("indices:admin/resize").additionalDimensions(RESIZE_TARGET);
        index("indices:admin/xpack/downsample").additionalDimensions(DOWNSAMPLE_TARGET);
        indexLike("indices:admin/rollover");
        indexLike("indices:admin/delete");
        indexLike("indices:admin/get");

        index("indices:admin/open");
        index("indices:admin/close");
        indexLike("indices:admin/block/add");
        indexLike("indices:admin/mappings/get");
        indexLike("indices:admin/mappings/fields/get");
        indexLike("indices:admin/mapping/put").performanceCritical();
        indexLike("indices:admin/mapping/auto_put").performanceCritical();

        indexLike("indices:admin/aliases") //
                .requestType(IndicesAliasesRequest.class)//
                .requestItems(IndicesAliasesRequest::getAliasActions, IndicesAliasesRequest.AliasActions::actionType)//
                .requiresAdditionalPrivilegesForItemType(AliasActions.Type.REMOVE_INDEX, "indices:admin/delete").additionalDimensions(ALIASES);

        indexLike("indices:admin/settings/update");
        indexLike("indices:admin/analyze");
        indexLike("indices:admin/auto_create").performanceCritical();

        cluster("indices:data/read/scroll/clear");
        cluster("indices:monitor/recovery");
        cluster("cluster:admin/nodes/reload_secure_settings");

        cluster("indices:data/read/async_search/submit") //
                .createsResource(ASYNC_SEARCH_RESOURCE_TYPE, objectAttr("id"), xContentInstantFromMillisFromResponse("expiration_time_in_millis"));

        cluster("indices:data/read/async_search/get") //
                .uses(new Resource(ASYNC_SEARCH_RESOURCE_TYPE, objectAttr("id")).ownerCheckBypassPermission("indices:searchguard:async_search/_all_owners"));

        cluster("indices:data/read/async_search/delete") //
                .deletes(new Resource(ASYNC_SEARCH_RESOURCE_TYPE, objectAttr("id")).ownerCheckBypassPermission("indices:searchguard:async_search/_all_owners"));

        cluster("cluster:monitor/async_search/status") //
                .uses(new Resource(ASYNC_SEARCH_RESOURCE_TYPE, objectAttr("id")).ownerCheckBypassPermission("indices:searchguard:async_search/_all_owners"));


        cluster("indices:searchguard:async_search/_all_owners");

        cluster("indices:data/read/sql") //
                 // type ASYNC_SEARCH_RESOURCE_TYPE because some operations are shared with async search, e.g. deletion indices:data/read/async_search/delete
                .createsResource(ASYNC_SEARCH_RESOURCE_TYPE, objectAttr("asyncExecutionId", "id"),
                        xContentInstantFromMillisFromRequest("keepAlive", "keepAlive"));
        cluster("indices:data/read/sql/async/get").uses(new Resource(ASYNC_SEARCH_RESOURCE_TYPE, objectAttr("id")));
        cluster("cluster:monitor/xpack/sql/async/status").uses(new Resource(ASYNC_SEARCH_RESOURCE_TYPE, objectAttr("id")));
        cluster("indices:data/read/sql/translate");
        cluster("indices:data/read/sql/close_cursor");

        // indices:data/read/esql is used for synchronous (POST /_query) as well as for asynchronous queries
        // (POST /_query/async). A synchronous query returns no async id; in that case, no owner is recorded.
        // The scope stays index-like, as roles grant this action as index permission (see SGS_READ).
        // The resource type is ASYNC_SEARCH_RESOURCE_TYPE because the deletion of an async ES|QL result is done by
        // the shared action indices:data/read/async_search/delete.
        indexLike(ESQL_QUERY_ACTION) //
                .createsResource(ASYNC_SEARCH_RESOURCE_TYPE, optionalObjectAttr("asyncExecutionId", "asyncExecutionId"),
                        xContentInstantFromMillisFromRequest("keepAlive", "keepAlive"));
        cluster("indices:data/read/esql/async/get") //
                .uses(new Resource(ASYNC_SEARCH_RESOURCE_TYPE, objectAttr("id"))
                        .ownerCheckBypassPermission("indices:searchguard:async_search/_all_owners"));
        cluster("indices:data/read/esql/async/stop") //
                .uses(new Resource(ASYNC_SEARCH_RESOURCE_TYPE, objectAttr("id"))
                        .ownerCheckBypassPermission("indices:searchguard:async_search/_all_owners"));

        // An ES|QL dataset makes the data source it refers to - and the credentials stored there - available for reading
        // the resource the dataset names. Index privileges on the name of the dataset are thus not sufficient for creating it.
        indexLike("indices:admin/esql/dataset/put") //
                .requiresAdditionalPrivileges(always(), "cluster:admin/esql/dataset/authorize_datasource");

        cluster("cluster:monitor/main");
        cluster("cluster:monitor/nodes/info");
        cluster("cluster:monitor/remote/info");
        cluster("cluster:monitor/nodes/stats");
        cluster("cluster:monitor/nodes/usage");
        cluster("cluster:monitor/nodes/hot_threads");
        cluster("cluster:monitor/tasks/lists");
        cluster("cluster:monitor/task/get");
        cluster("cluster:admin/tasks/cancel");

        cluster("cluster:admin/voting_config/add_exclusions");
        cluster("cluster:admin/voting_config/clear_exclusions");
        cluster("cluster:monitor/allocation/explain");
        cluster("cluster:monitor/stats");
        cluster("cluster:monitor/state");
        cluster("cluster:monitor/health");
        cluster("cluster:admin/settings/update");
        cluster("cluster:admin/reroute");
        cluster("cluster:monitor/task");
        cluster("cluster:admin/repository/put");
        cluster("cluster:admin/repository/get");
        cluster("cluster:admin/repository/delete");
        cluster("cluster:admin/repository/verify");
        cluster("cluster:admin/repository/_cleanup");
        cluster("cluster:admin/snapshot/get");
        cluster("cluster:admin/snapshot/delete");
        cluster("cluster:admin/snapshot/create");
        cluster("cluster:admin/snapshot/clone");

        cluster("cluster:admin/snapshot/restore")//
                .requestType(RestoreSnapshotRequest.class)//
                .requiresAdditionalPrivileges(always(), "indices:admin/create", "indices:data/write/index")
                // restore_over_existing replaces indices which exist and are open; without it, these have to be closed or deleted before
                .requiresAdditionalPrivileges(RestoreSnapshotRequest::restoreOverExisting, "indices:admin/delete");

        cluster("cluster:admin/snapshot/status");

        cluster("indices:data/write/reindex");

        cluster("indices:admin/template/put");
        cluster("indices:admin/template/get");
        cluster("indices:admin/template/delete");
        cluster("cluster:admin/component_template/put");
        cluster("cluster:admin/component_template/get");
        cluster("cluster:admin/component_template/delete");
        cluster("indices:admin/index_template/put");
        cluster("indices:admin/index_template/get");
        cluster("indices:admin/index_template/delete");
        cluster("indices:admin/index_template/simulate_index");
        cluster("indices:admin/index_template/simulate");

        indexLike("indices:admin/validate/query");
        indexLike("indices:admin/refresh").performanceCritical();
        indexLike("indices:admin/refresh[s]").performanceCritical();
        indexLike("indices:admin/flush");
        indexLike("indices:admin/forcemerge");
        indexLike("indices:admin/cache/clear");

        indexLike("indices:admin/aliases/get").additionalDimensions(ALIASES);
        index("indices:monitor/settings/get");

        indexLike("indices:data/read/field_caps").performanceCritical();

        cluster("cluster:admin/script/put");
        cluster("cluster:admin/script/get");
        cluster("cluster:admin/script/delete");
        cluster("cluster:admin/script_context/get");
        cluster("cluster:admin/script_language/get");
        
        cluster("cluster:admin/ingest/pipeline/put");
        cluster("cluster:admin/ingest/pipeline/get");
        cluster("cluster:admin/ingest/pipeline/delete");
        cluster("cluster:admin/ingest/pipeline/simulate");

        cluster("cluster:admin/persistent/start");
        cluster("cluster:admin/persistent/update_status");
        cluster("cluster:admin/persistent/completion");
        cluster("cluster:admin/persistent/remove");

        cluster("cluster:admin/indices/dangling/list");
        cluster("cluster:admin/indices/dangling/import");
        cluster("cluster:admin/indices/dangling/delete");
        cluster("cluster:admin/indices/dangling/find");

        cluster("cluster:admin/snapshot/status[nodes]");

        open("indices:admin/seq_no/add_retention_lease");
        open("indices:admin/seq_no/renew_retention_lease");
        open("indices:admin/seq_no/remove_retention_lease");

        cluster(ConfigUpdateAction.INSTANCE);
        cluster(GetComponentStateAction.INSTANCE);
        cluster(BulkConfigApi.GetAction.INSTANCE);
        cluster(BulkConfigApi.UpdateAction.INSTANCE);
        cluster(ConfigVarRefreshAction.INSTANCE);
        cluster(ConfigVarApi.GetAction.INSTANCE);
        cluster(ConfigVarApi.UpdateAction.INSTANCE);
        cluster(ConfigVarApi.DeleteAction.INSTANCE);
        cluster(ConfigVarApi.GetAllAction.INSTANCE);
        cluster(ConfigVarApi.UpdateAllAction.INSTANCE);
        cluster(InternalUsersConfigApi.GetAction.INSTANCE);
        cluster(InternalUsersConfigApi.DeleteAction.INSTANCE);
        cluster(InternalUsersConfigApi.PutAction.INSTANCE);
        cluster(InternalUsersConfigApi.PatchAction.INSTANCE);
        cluster(GetActivatedFrontendConfigAction.INSTANCE);
        cluster(SessionApi.CreateAction.INSTANCE);
        cluster(SessionApi.DeleteAction.INSTANCE);
        cluster(SessionApi.GetExtendedInfoAction.INSTANCE);

        cluster(LoginPrivileges.SESSION);

        tenant("kibana:saved_objects/_/read");
        tenant("kibana:saved_objects/_/write");

        open("cluster:admin/searchguard/license/info");
        open(WhoAmIAction.INSTANCE);

        dataStream("indices:admin/data_stream/create");
        dataStream("indices:admin/data_stream/get");
        dataStream("indices:admin/data_stream/migrate");
        dataStream("indices:admin/data_stream/modify");
        dataStream("indices:admin/data_stream/promote");
        dataStream("indices:admin/data_stream/delete");
        dataStream("indices:monitor/data_stream/stats");

        if (modulesRegistry != null) {
            for (ActionHandler action : modulesRegistry.getActions()) {
                builder.action(action.getAction());
            }
        }

        this.actionMap = builder.build();

        ImmutableSet.Builder<WellKnownAction<?, ?, ?>> clusterActions = new ImmutableSet.Builder<>(actionMap.size());
        ImmutableSet.Builder<WellKnownAction<?, ?, ?>> indexLikeActions = new ImmutableSet.Builder<>(actionMap.size());
        ImmutableSet.Builder<WellKnownAction<?, ?, ?>> indexLikeActionsPerformanceCritical= new ImmutableSet.Builder<>(actionMap.size());
        ImmutableSet.Builder<WellKnownAction<?, ?, ?>> tenantActions = new ImmutableSet.Builder<>();
        ImmutableSet.Builder<WellKnownAction<?, ?, ?>> openActions = new ImmutableSet.Builder<>();
        ImmutableSet.Builder<WellKnownAction<?, ?, ?>> allActions = new ImmutableSet.Builder<>(actionMap.size());

        for (Action action : actionMap.values()) {
            if (action.isOpen()) {
                openActions.add((WellKnownAction<?, ?, ?>) action);
            } else if (action.isClusterPrivilege()) {
                clusterActions.add((WellKnownAction<?, ?, ?>) action);
            } else if (action.isTenantPrivilege()) {
                tenantActions.add((WellKnownAction<?, ?, ?>) action);
            } else {
                indexLikeActions.add((WellKnownAction<?, ?, ?>) action);                
                if (((WellKnownAction<?, ?, ?>) action).isPerformanceCritical()) {
                    indexLikeActionsPerformanceCritical.add((WellKnownAction<?, ?, ?>) action);
                }
            }
            
            allActions.add((WellKnownAction<?, ?, ?>) action);
        }

        this.clusterActions = clusterActions.build();
        this.tenantActions = tenantActions.build();
        this.openActions = openActions.build();
        this.allActions = allActions.build();
        this.indexLikeActions = indexLikeActions.build();
        this.indexLikeActionsPerformanceCritical = indexLikeActionsPerformanceCritical.build();
    }

    public Action get(String actionName) {
        Action result = actionMap.get(actionName);

        if (result != null) {
            return result;
        } else {
            return new Action.OtherAction(actionName, getScope(actionName));
        }
    }

    public ImmutableSet<WellKnownAction<?, ?, ?>> clusterActions() {
        return clusterActions;
    }

    public ImmutableSet<WellKnownAction<?, ?, ?>> indexLikeActions() {
        return indexLikeActions;
    }

    public ImmutableSet<WellKnownAction<?, ?, ?>> indexLikeActionsPerformanceCritical() {
        return indexLikeActionsPerformanceCritical;
    }
    
    public ImmutableSet<WellKnownAction<?, ?, ?>> tenantActions() {
        return tenantActions;
    }
    
    public ImmutableSet<WellKnownAction<?, ?, ?>> openActions() {
        return openActions;
    }
    
    public ImmutableSet<WellKnownAction<?, ?, ?>> allActions() {
        return allActions;
    }

    private static Scope getScope(String action) {
        if (action.startsWith("indices:admin/data_stream/")) {
            return Scope.DATA_STREAM;
        } else if (action.startsWith("cluster:admin:searchguard:tenant:") || action.startsWith("kibana:saved_objects/")) {
            return Scope.TENANT;
        } else if (action.startsWith("searchguard:cluster:") || action.startsWith("cluster:")) {
            return Scope.CLUSTER;
        } else {
            return Scope.INDEX_LIKE;
        }
    }

    private <RequestType extends ActionRequest> ActionBuilder<RequestType, Void, Void> cluster(ActionType<?> actionType) {
        return builder.cluster(actionType);
    }

    private ActionBuilder<?, ?, ?> cluster(String action) {
        return builder.cluster(action);
    }

    private ActionBuilder<?, ?, ?> index(String action) {
        return builder.index(action);
    }
    
    private ActionBuilder<?, ?, ?> indexLike(String action) {
        return builder.indexLike(action);
    }

    private ActionBuilder<?, ?, ?> dataStream(String action) {
        return builder.dataStream(action);
    }

    private ActionBuilder<?, ?, ?> tenant(String action) {
        return builder.tenant(action);
    }

    private <RequestType extends ActionRequest> ActionBuilder<RequestType, Void, Void> open(ActionType<?> actionType) {
        return builder.open(actionType);
    }

    private ActionBuilder<?, ?, ?> open(String action) {
        return builder.open(action);
    }

    class Builder {

        private Map<String, ActionBuilder<?, ?, ?>> builders = new HashMap<>(300);

        <RequestType extends ActionRequest> ActionBuilder<RequestType, Void, Void> cluster(ActionType<?> actionType) {
            ActionBuilder<RequestType, Void, Void> builder = new ActionBuilder<RequestType, Void, Void>(actionType.name(), Scope.CLUSTER);
            builders.put(actionType.name(), builder);
            return builder;
        }

        ActionBuilder<?, ?, ?> cluster(String action) {
            ActionBuilder<ActionRequest, ?, ?> builder = new ActionBuilder<ActionRequest, Void, Void>(action, Scope.CLUSTER);
            builders.put(action, builder);
            return builder;
        }

        ActionBuilder<?, ?, ?> indexLike(ActionType<?> actionType) {
            ActionBuilder<ActionRequest, ?, ?> builder = new ActionBuilder<ActionRequest, Void, Void>(actionType.name(), Scope.INDEX_LIKE);
            builders.put(actionType.name(), builder);
            return builder;
        }

        ActionBuilder<?, ?, ?> indexLike(String action) {
            ActionBuilder<ActionRequest, ?, ?> builder = new ActionBuilder<ActionRequest, Void, Void>(action, Scope.INDEX_LIKE);
            builders.put(action, builder);
            return builder;
        }

        ActionBuilder<?, ?, ?> index(ActionType<?> actionType) {
            ActionBuilder<ActionRequest, ?, ?> builder = new ActionBuilder<ActionRequest, Void, Void>(actionType.name(), Scope.INDEX);
            builders.put(actionType.name(), builder);
            return builder;
        }

        ActionBuilder<?, ?, ?> index(String action) {
            ActionBuilder<ActionRequest, ?, ?> builder = new ActionBuilder<ActionRequest, Void, Void>(action, Scope.INDEX);
            builders.put(action, builder);
            return builder;
        }

        ActionBuilder<?, ?, ?> alias(ActionType<?> actionType) {
            ActionBuilder<ActionRequest, ?, ?> builder = new ActionBuilder<ActionRequest, Void, Void>(actionType.name(), Scope.ALIAS);
            builders.put(actionType.name(), builder);
            return builder;
        }

        ActionBuilder<?, ?, ?> dataStream(String action) {
            ActionBuilder<ActionRequest, ?, ?> builder = new ActionBuilder<ActionRequest, Void, Void>(action, Scope.DATA_STREAM);
            builders.put(action, builder);
            return builder;
        }

        ActionBuilder<?, ?, ?> tenant(String action) {
            ActionBuilder<ActionRequest, ?, ?> builder = new ActionBuilder<ActionRequest, Void, Void>(action, Scope.TENANT);
            builders.put(action, builder);
            return builder;
        }

        <RequestType extends ActionRequest> ActionBuilder<RequestType, Void, Void> open(ActionType<?> actionType) {
            ActionBuilder<RequestType, Void, Void> builder = new ActionBuilder<RequestType, Void, Void>(actionType.name(), Scope.OPEN);
            builders.put(actionType.name(), builder);
            return builder;
        }

        ActionBuilder<?, ?, ?> open(String action) {
            ActionBuilder<ActionRequest, ?, ?> builder = new ActionBuilder<ActionRequest, Void, Void>(action, Scope.OPEN);
            builders.put(action, builder);
            return builder;
        }

        ActionBuilder<?, ?, ?> action(ActionType<?> actionType) {
            ActionBuilder<ActionRequest, ?, ?> builder = new ActionBuilder<ActionRequest, Void, Void>(actionType.name(), getScope(actionType.name()));
            builders.put(actionType.name(), builder);
            return builder;
        }

        ImmutableMap<String, Action> build() {
            ImmutableMap.Builder<String, Action> result = new ImmutableMap.Builder<>(builders.size());

            for (ActionBuilder<?, ?, ?> builder : builders.values()) {
                Action action = builder.build();

                result.with(builder.actionName, action);
            }

            builders = null;

            return result.build();
        }

    }

    class ActionBuilder<RequestType extends ActionRequest, RequestItem, RequestItemType> {

        private Class<RequestType> requestType;
        private String requestTypeName;

        private String actionName;
        private Class<Enum<?>> requestItemTypeEnum;
        private NewResource createsResource;
        private List<Resource> usesResources = new ArrayList<>();
        private List<RequestPropertyModifier<?>> requestProperyModifiers = new ArrayList<>();
        private List<AdditionalPrivileges<RequestType, RequestItem>> additionalPrivileges = new ArrayList<>();
        private Map<RequestItemType, ImmutableSet<String>> additionalPrivilegesByItemType;
        private Scope scope;
        private Function<RequestType, Collection<RequestItem>> requestItemFunction;
        private Function<RequestItem, RequestItemType> requestItemTypeFunction;
        private AliasDataStreamHandling aliasDataStreamHandling = AliasDataStreamHandling.RESOLVE_IF_NECESSARY;
        private Meta.Alias.ResolutionMode aliasResolutionMode = Meta.Alias.ResolutionMode.NORMAL;
        private ImmutableSet<Action.AdditionalDimension> additionalDimensions = ImmutableSet.empty();
        private boolean performanceCritical = false;

        ActionBuilder(String actionName, Scope scope) {
            this.actionName = actionName;
            this.scope = scope;
        }

        <NewRequestType extends ActionRequest> ActionBuilder<NewRequestType, RequestItem, RequestItemType> requestType(
                Class<NewRequestType> requestType) {
            if (this.requestType != null && !this.requestType.equals(requestType)) {
                throw new IllegalStateException("Request type was already set: " + requestType + " vs " + this.requestType);
            }

            @SuppressWarnings("unchecked")
            ActionBuilder<NewRequestType, RequestItem, RequestItemType> newRequestTypeBuilder = (ActionBuilder<NewRequestType, RequestItem, RequestItemType>) this;
            newRequestTypeBuilder.requestType = requestType;
            return newRequestTypeBuilder;
        }

        @SuppressWarnings("unchecked")
        ActionBuilder<RequestType, RequestItem, RequestItemType> requestType(String requestType) {
            try {
                this.requestType = (Class<RequestType>) Class.forName(requestType);
            } catch (ClassNotFoundException e) {
                requestTypeName = requestType;
            }
            return this;
        }

        ActionBuilder<RequestType, RequestItem, RequestItemType> performanceCritical() {
            this.performanceCritical = true;
            return this;
        }

        <NewRequestItem> ActionBuilder<RequestType, NewRequestItem, RequestItemType> requestItems(
                Function<RequestType, Collection<NewRequestItem>> function) {
            @SuppressWarnings("unchecked")
            ActionBuilder<RequestType, NewRequestItem, RequestItemType> newRequestTypeBuilder = (ActionBuilder<RequestType, NewRequestItem, RequestItemType>) this;

            newRequestTypeBuilder.requestItemFunction = function;

            return newRequestTypeBuilder;
        }

        <NewRequestItem, NewRequestItemType> ActionBuilder<RequestType, NewRequestItem, NewRequestItemType> requestItems(
                Function<RequestType, Collection<NewRequestItem>> function, Function<NewRequestItem, NewRequestItemType> requestItemTypeFunction) {
            @SuppressWarnings("unchecked")
            ActionBuilder<RequestType, NewRequestItem, NewRequestItemType> newRequestTypeBuilder = (ActionBuilder<RequestType, NewRequestItem, NewRequestItemType>) this;

            newRequestTypeBuilder.requestItemFunction = function;
            newRequestTypeBuilder.requestItemTypeFunction = requestItemTypeFunction;

            return newRequestTypeBuilder;
        }

        <NewRequestItem, NewRequestItemType> ActionBuilder<RequestType, NewRequestItem, NewRequestItemType> requestItemsA(
                Function<RequestType, NewRequestItem[]> function, Function<NewRequestItem, NewRequestItemType> requestItemTypeFunction) {
            @SuppressWarnings("unchecked")
            ActionBuilder<RequestType, NewRequestItem, NewRequestItemType> newRequestTypeBuilder = (ActionBuilder<RequestType, NewRequestItem, NewRequestItemType>) this;

            newRequestTypeBuilder.requestItemFunction = (r) -> Arrays.asList(function.apply(r));
            newRequestTypeBuilder.requestItemTypeFunction = requestItemTypeFunction;

            return newRequestTypeBuilder;
        }

        ActionBuilder<RequestType, RequestItem, RequestItemType> requiresAdditionalPrivileges(Predicate<RequestType> condition, String privilege,
                String... morePrivileges) {
            additionalPrivileges.add(new AdditionalPrivileges<RequestType, RequestItem>(ImmutableSet.of(privilege, morePrivileges), condition));

            return this;
        }

        ActionBuilder<RequestType, RequestItem, RequestItemType> requiresAdditionalPrivilegesForItemType(RequestItemType requestItemType,
                String privilege, String... morePrivileges) {
            ImmutableSet<String> privileges = ImmutableSet.of(privilege, morePrivileges);

            if (additionalPrivilegesByItemType == null) {
                if (Enum.class.isAssignableFrom(requestItemType.getClass())) {
                    @SuppressWarnings("unchecked")
                    Class<RequestItemType> requestItemTypeClass = (Class<RequestItemType>) requestItemType.getClass();
                    @SuppressWarnings({ "rawtypes", "unchecked" })
                    Map<RequestItemType, ImmutableSet<String>> additionalPrivilegesByItemType = new EnumMap(requestItemTypeClass);
                    this.additionalPrivilegesByItemType = additionalPrivilegesByItemType;
                    @SuppressWarnings("unchecked")
                    Class<Enum<?>> enumClass = (Class<Enum<?>>) requestItemType.getClass();
                    requestItemTypeEnum = enumClass;
                } else {
                    additionalPrivilegesByItemType = new HashMap<>();
                }
            }

            ImmutableSet<String> existingPrivileges = additionalPrivilegesByItemType.get(requestItemType);

            if (existingPrivileges == null) {
                additionalPrivilegesByItemType.put(requestItemType, privileges);
            } else {
                additionalPrivilegesByItemType.put(requestItemType, privileges.with(existingPrivileges));
            }

            return this;
        }

        ActionBuilder<RequestType, RequestItem, RequestItemType> additionalDimensions(Action.AdditionalDimension... additionalDimensions) {
            this.additionalDimensions = ImmutableSet.ofArray(additionalDimensions);

            return this;
        }

        ActionBuilder<RequestType, RequestItem, RequestItemType> createsResource(String type, Function<ActionResponse, Object> id,
                BiFunction<ActionRequest, ActionResponse, Instant> expiresAfter) {
            createsResource = new NewResource(type, (request, response) -> id.apply(response), expiresAfter);
            return this;
        }

        ActionBuilder<RequestType, RequestItem, RequestItemType> createsResource(String type, BiFunction<ActionRequest, ActionResponse, Object> id,
                BiFunction<ActionRequest, ActionResponse, Instant> expiresAfter) {
            createsResource = new NewResource(type, id, expiresAfter);
            return this;
        }

        ActionBuilder<RequestType, RequestItem, RequestItemType> uses(Resource resource) {
            usesResources.add(resource);
            return this;
        }

        ActionBuilder<RequestType, RequestItem, RequestItemType> deletes(Resource resource) {
            usesResources.add(resource.deleteAction(true));
            return this;
        }

        ActionBuilder<RequestType, RequestItem, RequestItemType> doNotResolveAliasesOrDataStreams() {
            this.aliasDataStreamHandling = AliasDataStreamHandling.DO_NOT_RESOLVE;
            return this;
        }

        ActionBuilder<RequestType, RequestItem, RequestItemType> aliasesResolveToWriteTarget() {
            this.aliasResolutionMode = Meta.Alias.ResolutionMode.TO_WRITE_TARGET;
            return this;
        }

        <PropertyType> ActionBuilder<RequestType, RequestItem, RequestItemType> setRequestProperty(String name, Class<PropertyType> type,
                Function<PropertyType, PropertyType> function) {
            requestProperyModifiers.add(new RequestPropertyModifier<>(ReflectiveAttributeAccessors.objectAttr(name, type),
                    ReflectiveAttributeAccessors.setObjectAttr(name, type), type, function));
            return this;
        }

        Action build() {
            Action.WellKnownAction.Resources resources = null;

            if (createsResource != null || !usesResources.isEmpty()) {
                resources = new Action.WellKnownAction.Resources(createsResource, usesResources);
            }

            Action.WellKnownAction.RequestItems<RequestType, RequestItem, RequestItemType> requestItems = null;

            if (requestItemTypeFunction != null || requestItemTypeEnum != null || requestItemTypeFunction != null) {
                requestItems = new Action.WellKnownAction.RequestItems<RequestType, RequestItem, RequestItemType>(requestItemTypeFunction,
                        requestItemFunction, additionalPrivilegesByItemType, requestItemTypeEnum, Actions.this);
            }

            return new Action.WellKnownAction<RequestType, RequestItem, RequestItemType>(actionName, scope, requestType, requestTypeName,
                    ImmutableList.of(additionalPrivileges),
                    additionalPrivilegesByItemType != null ? ImmutableMap.of(additionalPrivilegesByItemType) : ImmutableMap.empty(), requestItems,
                    resources, this.aliasDataStreamHandling, aliasResolutionMode, additionalDimensions, performanceCritical, Actions.this);
        }

    }

    static <O> Function<O, Object> xContentAttr(String name) {
        return (actionResponse) -> AttributeValueFromXContent.get(XContentObjectConverter.convertOrNull(actionResponse), name);
    }

    /**
     * Like ReflectiveAttributeAccessors.objectAttr(), but unwraps Optional values. Necessary for attributes like
     * EsqlQueryResponse.asyncExecutionId(), which return an Optional.
     */
    static <O> Function<O, Object> optionalObjectAttr(String name, String methodName) {
        Function<O, Object> accessor = ReflectiveAttributeAccessors.objectAttr(name, methodName);

        return (object) -> {
            Object value = accessor.apply(object);
            return value instanceof Optional<?> optional ? optional.orElse(null) : value;
        };
    }

    static BiFunction<ActionRequest, ActionResponse, Instant> xContentInstantFromMillisFromResponse(String name) {
        Function<Object, Instant> objectInstantFunction = xContentInstantFromMillis(name);
        return (actionRequest, actionResponse) -> {
            return objectInstantFunction.apply(actionResponse);
        };
    }

    static BiFunction<ActionRequest, ActionResponse, Instant> xContentInstantFromMillisFromRequest(String name, String methodName) {
        return (actionRequest, actionResponse) -> {
            Object keepAlive = ReflectiveAttributeAccessors.objectAttr(name, methodName).apply(actionRequest);
            Instant instant = null;
            if (keepAlive instanceof TimeValue timeValue) {
                instant = Instant.now().plusMillis(timeValue.millis());
            }
            log.debug("Expiration time of async SQL request is {}", instant);
            return instant;
        };
    }

    static <O> Function<O, Instant> xContentInstantFromMillis(String name) {
        return (actionResponse) -> {
            Object value = AttributeValueFromXContent.get(XContentObjectConverter.convertOrNull(actionResponse), name);

            if (value instanceof Number) {
                return Instant.ofEpochMilli(((Number) value).longValue());
            } else if (value == null) {
                return null;
            } else {
                throw new RuntimeException("Unexpected value " + value + " for attribute " + name);
            }
        };
    }

    static <T> Predicate<T> ifNotEmpty(Function<T, Collection<?>> itemFunction) {
        return (t) -> {
            Collection<?> items = itemFunction.apply(t);

            return items != null && !items.isEmpty();
        };
    }

    static <Request extends ActionRequest> Predicate<Request> always() {
        return (request) -> true;
    }
    
    private static Actions forTestsInstance;
    
    /**
     * For testing only
     */
    public synchronized static Actions forTests() {
        if (forTestsInstance == null) {
            LogConfigurator.configureESLogging();
            forTestsInstance = new Actions(null);
        }
        
        return forTestsInstance;
    }

}
