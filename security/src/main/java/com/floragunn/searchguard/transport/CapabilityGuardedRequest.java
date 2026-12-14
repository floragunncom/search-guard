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

package com.floragunn.searchguard.transport;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.Executor;

import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.support.ChannelActionListener;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.transport.AbstractTransportRequest;
import org.elasticsearch.transport.ActionNotFoundTransportException;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.transport.TransportException;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.transport.TransportResponseHandler;
import org.elasticsearch.transport.TransportService;

import com.floragunn.fluent.collections.ImmutableMap;
import com.floragunn.searchguard.SearchGuardCapabilities;
import com.floragunn.searchguard.authz.EsqlSupport;

/**
 * Wraps a transport request so that the receiving node only executes it if all nodes of its cluster support a
 * capability. A header could not do this, as nodes of an older version of Search Guard would ignore it; these nodes do
 * not know this action and thus refuse the request. Used for the requests which a cluster sends to remote clusters and
 * which are only safe if the remote cluster authorizes them.
 * <p>
 * The response is the response of the wrapped request, so the sender reads it with the response handler of the wrapped
 * request.
 * <p>
 * Tasks: the wrapper creates a CancellableTask, and the receiving node executes the wrapped request as its child. ES
 * cancels the tasks received over a connection when that connection closes, and the bans of a cancelled parent task
 * reach the wrapped request through the wrapper task.
 */
public class CapabilityGuardedRequest extends AbstractTransportRequest {

    public static final String ACTION_NAME = "internal:searchguard/capability_guarded";

    /**
     * The actions which are sent wrapped, and the capability each one requires. The receiving node also uses this as an
     * allowlist: it only reads wrapped requests of these actions.
     */
    static final ImmutableMap<String, String> GUARDED_ACTIONS = ImmutableMap.of(EsqlSupport.CLUSTER_ACTION,
            EsqlSupport.DATA_NODE_AUTHZ_CAPABILITY);

    private final String capability;
    private final String action;
    private final TransportRequest request;

    CapabilityGuardedRequest(String capability, String action, TransportRequest request) {
        this.capability = capability;
        this.action = action;
        this.request = request;
        setParentTask(request.getParentTask());
    }

    CapabilityGuardedRequest(StreamInput in, TransportService transportService) throws IOException {
        super(in);
        this.capability = in.readString();
        this.action = in.readString();

        if (!GUARDED_ACTIONS.containsKey(this.action)) {
            throw new IllegalArgumentException("The action " + this.action + " cannot be sent as " + ACTION_NAME);
        }

        this.request = transportService.getRequestHandler(this.action).newRequest(in);
    }

    /**
     * The format cannot be gated by a TransportVersion, as it may change between Search Guard versions on the same
     * Elasticsearch version. Any change of the format thus requires a new ACTION_NAME.
     */
    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeString(capability);
        out.writeString(action);
        request.writeTo(out);
    }

    @Override
    public Task createTask(long id, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
        return new CancellableTask(id, type, action, getDescription(), parentTaskId, headers);
    }

    @Override
    public String getDescription() {
        return capability + ": " + action;
    }

    @Override
    public void incRef() {
        request.incRef();
    }

    @Override
    public boolean tryIncRef() {
        return request.tryIncRef();
    }

    @Override
    public boolean decRef() {
        return request.decRef();
    }

    @Override
    public boolean hasReferences() {
        return request.hasReferences();
    }

    String getCapability() {
        return capability;
    }

    String getAction() {
        return action;
    }

    TransportRequest getRequest() {
        return request;
    }

    /**
     * Returns the request to be sent instead of the given one, or null if the action is sent as it is.
     */
    static CapabilityGuardedRequest wrapIfGuarded(String action, TransportRequest request) {
        String capability = GUARDED_ACTIONS.get(action);
        return capability != null ? new CapabilityGuardedRequest(capability, action, request) : null;
    }

    public static void registerHandler(TransportService transportService, SearchGuardCapabilities capabilities) {
        transportService.registerRequestHandler(ACTION_NAME, EsExecutors.DIRECT_EXECUTOR_SERVICE,
                (in) -> new CapabilityGuardedRequest(in, transportService), (request, channel, task) -> {
                    // The capability of the action is checked as well, so that the sender cannot choose a weaker one
                    if (!capabilities.hasCapability(GUARDED_ACTIONS.get(request.action)) || !capabilities.hasCapability(request.capability)) {
                        channel.sendResponse(new ElasticsearchSecurityException("Cannot execute " + request.action + " on node "
                                + transportService.getLocalNode().getName() + ": not all nodes of its cluster support the capability "
                                + request.capability + ". Nodes which run an older version of Search Guard do not support it, and it is not"
                                + " reported if the feature is disabled in elasticsearch.yml.", RestStatus.FORBIDDEN));
                        return;
                    }

                    // The wrapped request is sent to the local node, which hands the response object to the handler without
                    // serializing it. Thus, the reader is never used.
                    transportService.sendChildRequest(transportService.getLocalNode(), request.action, request.request, task,
                            TransportRequestOptions.EMPTY, new ActionListenerResponseHandler<TransportResponse>(new ChannelActionListener<>(channel),
                                    (in) -> {
                                        throw new UnsupportedOperationException("Responses of local requests are not deserialized");
                                    }, EsExecutors.DIRECT_EXECUTOR_SERVICE));
                });
    }

    /**
     * A node which does not know ACTION_NAME runs an older version of Search Guard, or Search Guard in SSL only mode; in
     * both cases, the wrapped request would not be authorized. The resulting failure is turned into a 403 which names the
     * cause.
     */
    static <T extends TransportResponse> TransportResponseHandler<T> refuseIfUnknownToNode(TransportResponseHandler<T> handler,
            DiscoveryNode node, String action) {
        return new TransportResponseHandler<T>() {

            @Override
            public T read(StreamInput in) throws IOException {
                return handler.read(in);
            }

            @Override
            public Executor executor() {
                return handler.executor();
            }

            @Override
            public void handleResponse(T response) {
                handler.handleResponse(response);
            }

            @Override
            public void handleException(TransportException exception) {
                if (exception.unwrapCause() instanceof ActionNotFoundTransportException notFound && ACTION_NAME.equals(notFound.action())) {
                    handler.handleException(new RemoteTransportException("Cannot execute " + action + " on node " + node.getName(),
                            new ElasticsearchSecurityException("Cannot execute " + action + " on node " + node.getName() + " (" + node.getAddress()
                                    + "): the node does not authorize it. It runs an older version of Search Guard, or Search Guard in SSL only"
                                    + " mode.",
                                    RestStatus.FORBIDDEN)));
                } else {
                    handler.handleException(exception);
                }
            }
        };
    }
}
