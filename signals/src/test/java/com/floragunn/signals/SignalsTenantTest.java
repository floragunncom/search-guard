/*
 * Copyright 2020-2025 floragunn GmbH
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

package com.floragunn.signals;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import com.floragunn.searchguard.test.TestSgConfig;
import com.floragunn.signals.proxy.service.HttpProxyHostRegistry;
import com.floragunn.signals.truststore.service.TrustManagerRegistry;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.awaitility.Awaitility;
import org.elasticsearch.action.get.GetRequest;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.support.WriteRequest.RefreshPolicy;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.features.FeatureService;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.node.PluginAwareNode;
import org.elasticsearch.script.ScriptService;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Ignore;
import org.junit.Test;
import org.mockito.Mockito;

import com.floragunn.codova.documents.DocNode;
import com.floragunn.codova.config.temporal.DurationFormat;
import com.floragunn.codova.validation.ConfigValidationException;
import com.floragunn.codova.validation.ValidatingDocNode;
import com.floragunn.codova.validation.ValidationErrors;
import com.floragunn.searchguard.internalauthtoken.InternalAuthTokenProvider;
import com.floragunn.searchguard.support.PrivilegedConfigClient;
import com.floragunn.searchguard.test.helper.cluster.LocalCluster;
import com.floragunn.searchguard.user.User;
import com.floragunn.searchsupport.diag.DiagnosticContext;
import com.floragunn.signals.execution.ActionExecutionException;
import com.floragunn.signals.execution.WatchExecutionContext;
import com.floragunn.signals.settings.SignalsSettings;
import com.floragunn.signals.watch.Watch;
import com.floragunn.signals.watch.WatchBuilder;
import com.floragunn.signals.watch.action.handlers.ActionExecutionResult;
import com.floragunn.signals.watch.action.handlers.ActionHandler;
import com.floragunn.signals.watch.common.Ack;
import com.floragunn.signals.watch.init.WatchInitializationService;

import net.jcip.annotations.NotThreadSafe;

import static com.floragunn.searchguard.test.TestSgConfig.Role.ALL_ACCESS;
import static com.floragunn.signals.watch.common.ValidationLevel.STRICT;

@NotThreadSafe
public class SignalsTenantTest {

    private static final Logger log = LogManager.getLogger(SignalsTenantTest.class);
    private static TestSgConfig.User USER_CERTIFICATE = new TestSgConfig.User("certificate-user").roles(ALL_ACCESS);

    public static final String UPLOADED_TRUSTSTORE_ID = "uploaded-truststore-id";

    @ClassRule
    public static LocalCluster.Embedded cluster = new LocalCluster.Builder().singleNode().sslEnabled().resources("sg_config/no-tenants")
            .nodeSettings("signals.enabled", true, "signals.index_names.log", "signals_main_log", "searchguard.enterprise_modules_enabled", false)
            .enableModule(SignalsModule.class).waitForComponents("signals").user(USER_CERTIFICATE).embedded().build();

    private static ClusterService clusterService;
    private static NodeEnvironment nodeEnvironment;
    private static NamedXContentRegistry xContentRegistry;
    private static ScriptService scriptService;
    private static InternalAuthTokenProvider internalAuthTokenProvider;
    private static DiagnosticContext diagnosticContext;
    private static TrustManagerRegistry trustManagerRegistry;
    private static HttpProxyHostRegistry httpProxyHostRegistry;
    private static FeatureService featureService;
    private static final User UHURA = User.forUser("uhura").backendRoles("signals_admin", "all_access").build();

    @BeforeClass
    public static void setupTestData() throws Throwable {

        cluster.before();

        PluginAwareNode node = cluster.node();

        clusterService = node.injector().getInstance(ClusterService.class);
        xContentRegistry = node.injector().getInstance(NamedXContentRegistry.class);
        scriptService = node.injector().getInstance(ScriptService.class);
        internalAuthTokenProvider = node.injector().getInstance(InternalAuthTokenProvider.class);
        nodeEnvironment = node.injector().getInstance(NodeEnvironment.class);
        diagnosticContext = node.injector().getInstance(DiagnosticContext.class);
        trustManagerRegistry =  cluster.getInjectable(Signals.class).getTruststoreRegistry();
        httpProxyHostRegistry =  cluster.getInjectable(Signals.class).getHttpProxyHostRegistry();
        featureService =  cluster.getInjectable(Signals.class).getFeatureService();

        Client privilegedConfigClient = PrivilegedConfigClient.adapt(cluster.getInternalNodeClient());
        Client client = cluster.getInternalNodeClient();
        Watch watch = new WatchBuilder("test").cronTrigger("*/2 * * * * ?").search("testsource").query("{\"match_all\" : {} }").as("testsearch")
                .put("{\"bla\": {\"blub\": 42}}").as("teststatic").then().index("testsink").name("testsink").throttledFor("5s").build();

        watch.setTenant("test");

        XContentBuilder xContentBuilder = XContentFactory.jsonBuilder();

        watch.toXContent(xContentBuilder, ToXContent.EMPTY_PARAMS);

        privilegedConfigClient.index(
                new IndexRequest(".signals_watches").setRefreshPolicy(RefreshPolicy.IMMEDIATE).source(xContentBuilder).id("test/test_watch"))
                .actionGet();

        client.index(new IndexRequest("testsource").source(XContentType.JSON, "key1", "val1", "key2", "val2")).actionGet();

        client.index(new IndexRequest("testsource").setRefreshPolicy(RefreshPolicy.IMMEDIATE).source(XContentType.JSON, "a", "x", "b", "y"))
                .actionGet();
        client.index(new IndexRequest("testsource").setRefreshPolicy(RefreshPolicy.IMMEDIATE).source(XContentType.JSON, "a", "xx", "b", "yy"))
                .actionGet();

    }

    @Ignore("TODO why is this ignored?")
    @Test
    public void initializationTest() throws Exception {

        Client client = cluster.getInternalNodeClient();

        Settings settings = Settings.builder().build();

        try (SignalsTenant tenant = new SignalsTenant("test", client, clusterService, nodeEnvironment, scriptService, xContentRegistry,
                internalAuthTokenProvider, new SignalsSettings(settings), null, diagnosticContext, //
                Mockito.mock(ThreadPool.class), trustManagerRegistry, httpProxyHostRegistry, featureService)) {
            tenant.init();
            Assert.assertEquals(1, tenant.getLocalWatchCount());
            Assert.assertTrue(tenant.runsWatchLocally("test_watch"));
        }
    }

    @Ignore("TODO somethings wrong with mockito here")
    @Test
    public void nodeFilterTest() throws Exception {

        Client client = cluster.getInternalNodeClient();

        SignalsSettings settings = Mockito.mock(SignalsSettings.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(settings.getTenant("test").getNodeFilter()).thenReturn("unknown_attr:true");

        try (SignalsTenant tenant = new SignalsTenant("test", client, clusterService, nodeEnvironment, scriptService, xContentRegistry,
                internalAuthTokenProvider, settings, null, diagnosticContext, Mockito.mock(ThreadPool.class),
                trustManagerRegistry, httpProxyHostRegistry, featureService)) {
            tenant.init();

            Assert.assertEquals(0, tenant.getLocalWatchCount());
            Assert.assertFalse(tenant.runsWatchLocally("test_watch"));
        }
    }

    @Test
    public void failoverTest() throws Exception {
        Ack ackedTime1;

        Client client = cluster.getInternalNodeClient();

        Settings settings = Settings.builder().build();

        try (SignalsTenant tenant = new SignalsTenant("failover_test", client, clusterService, nodeEnvironment, scriptService, xContentRegistry,
                internalAuthTokenProvider, new SignalsSettings(settings), null, diagnosticContext, Mockito.mock(ThreadPool.class),
                trustManagerRegistry, httpProxyHostRegistry, featureService)) {
            tenant.init();

            Watch watch = new WatchBuilder("test_watch").atInterval("100ms").search("testsource").query("{\"match_all\" : {} }").as("testsearch")
                    .put("{\"bla\": {\"blub\": 42}}").as("teststatic").then().index("testsink").name("testsink").build();

            tenant.addWatch(watch, UHURA, STRICT);

            for (int i = 0; i < 20; i++) {
                Thread.sleep(100);

                if (tenant.getLocalWatchCount() != 0) {
                    break;
                }
            }

            Assert.assertEquals(1, tenant.getLocalWatchCount());
            Assert.assertTrue(tenant.runsWatchLocally("test_watch"));

            Thread.sleep(500);

            List<String> ackedActions = new ArrayList<>(tenant.ack("test_watch", new User("horst")).keySet());
            Assert.assertEquals(Arrays.asList("testsink"), ackedActions);

            ackedTime1 = tenant.getWatchStateManager().getWatchState("test_watch").getActionState("testsink").getAcked();

            Assert.assertNotNull(ackedTime1);

            Thread.sleep(500);
        }

        Thread.sleep(1000);

        try (SignalsTenant tenant = new SignalsTenant("failover_test", client, clusterService, nodeEnvironment, scriptService, xContentRegistry,
                internalAuthTokenProvider, new SignalsSettings(settings), null, diagnosticContext, Mockito.mock(ThreadPool.class),
                trustManagerRegistry, httpProxyHostRegistry, featureService)) {
            tenant.init();

            for (int i = 0; i < 20; i++) {
                Thread.sleep(100);

                if (tenant.getLocalWatchCount() != 0) {
                    break;
                }
            }

            Assert.assertEquals(1, tenant.getLocalWatchCount());
            Assert.assertTrue(tenant.runsWatchLocally("test_watch"));

            Ack ackedTime2 = tenant.getWatchStateManager().getWatchState("test_watch").getActionState("testsink").getAcked();

            Assert.assertEquals(ackedTime1, ackedTime2);
        }

    }

    @Test
    public void failoverWhileRunningTest() throws Exception {

        Client client = cluster.getInternalNodeClient();

        Settings settings = Settings.builder().build();

        try (SignalsTenant tenant = new SignalsTenant("failover_while_running_test", client, clusterService, nodeEnvironment, scriptService,
                xContentRegistry, internalAuthTokenProvider, new SignalsSettings(settings), null, diagnosticContext,//
                Mockito.mock(ThreadPool.class), trustManagerRegistry, httpProxyHostRegistry, featureService)) {
            tenant.init();

            Watch watch = new WatchBuilder("test_watch").atInterval("100ms").search("testsource").query("{\"match_all\" : {} }").as("testsearch")
                    .put("{\"bla\": {\"blub\": 42}}").as("teststatic").then().act(new SleepAction(Duration.ofSeconds(4))).name("sleep").and()
                    .index("failover_while_running_testsink").name("testsink").build();

            tenant.addWatch(watch, UHURA, STRICT);

            for (int i = 0; i < 20; i++) {
                Thread.sleep(100);

                if (tenant.getLocalWatchCount() != 0) {
                    break;
                }
            }

            Assert.assertEquals(1, tenant.getLocalWatchCount());
            Assert.assertTrue(tenant.runsWatchLocally("test_watch"));

            Thread.sleep(500);

            tenant.shutdownHard();
        }

        //System.out.println("~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~");

        Thread.sleep(1000);

        //System.out.println("~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~");

        try (SignalsTenant tenant = new SignalsTenant("failover_while_running_test", client, clusterService, nodeEnvironment, scriptService,
                xContentRegistry, internalAuthTokenProvider, new SignalsSettings(settings), null, diagnosticContext,
                Mockito.mock(ThreadPool.class), trustManagerRegistry, httpProxyHostRegistry, featureService)) {
            tenant.init();

            for (int i = 0; i < 20; i++) {
                Thread.sleep(100);

                if (tenant.getLocalWatchCount() != 0) {
                    break;
                }
            }

            Assert.assertEquals(1, tenant.getLocalWatchCount());
            Assert.assertTrue(tenant.runsWatchLocally("test_watch"));
        }

    }

    /**
     * Simulates a node that was killed while a watch was executing: the trigger state of the watch is left in state EXECUTING, carrying the
     * id of the local node. Unlike {@link #failoverWhileRunningTest()}, no execution thread survives that could put the state back to
     * WAITING when finishing. As the node id persists over restarts, the restarted tenant must reset the trigger and resume executing the
     * watch.
     */
    @Test
    public void failoverAfterKilledWhileRunningTest() throws Exception {
        String tenantName = "killed_while_running_test";
        String watchId = "test_watch";
        String sinkIndex = "killed_while_running_testsink";

        Client client = cluster.getInternalNodeClient();
        Client privilegedConfigClient = PrivilegedConfigClient.adapt(client);
        Settings settings = Settings.builder().build();
        String triggerStateIndex = new SignalsSettings(settings).getStaticSettings().getIndexNames().getWatchesTriggerState();

        try (SignalsTenant tenant = new SignalsTenant(tenantName, client, clusterService, nodeEnvironment, scriptService, xContentRegistry,
                internalAuthTokenProvider, new SignalsSettings(settings), null, diagnosticContext, Mockito.mock(ThreadPool.class),
                trustManagerRegistry, httpProxyHostRegistry, featureService)) {
            tenant.init();

            Watch watch = new WatchBuilder(watchId).atInterval("1s").search("testsource").query("{\"match_all\" : {} }").as("testsearch")
                    .put("{\"bla\": {\"blub\": 42}}").as("teststatic").then().index(sinkIndex).throttledFor("0").name("testsink").build();

            tenant.addWatch(watch, UHURA, STRICT);

            Awaitility.await().until(() -> tenant.runsWatchLocally(watchId));
            Awaitility.await().until(() -> countDocs(client, sinkIndex) > 0);
        }

        String triggerStateId = findTriggerStateId(privilegedConfigClient, triggerStateIndex, tenantName, watchId);

        // The trigger state is written asynchronously, so writes of the tenant shut down above might still be in flight. Thus, the state
        // is only overwritten if it was not changed between reading and writing it.
        Awaitility.await("stale EXECUTING state is planted").until(() -> {
            GetResponse getResponse = privilegedConfigClient.get(new GetRequest(triggerStateIndex, triggerStateId)).actionGet();
            DocNode state = DocNode.wrap(getResponse.getSourceAsMap());

            try {
                privilegedConfigClient.index(new IndexRequest(triggerStateIndex).id(triggerStateId).setIfSeqNo(getResponse.getSeqNo())
                        .setIfPrimaryTerm(getResponse.getPrimaryTerm()).setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                        .source(state.with("state", "EXECUTING").with("node", nodeEnvironment.nodeId()).toJsonString(), XContentType.JSON))
                        .actionGet();
                return true;
            } catch (VersionConflictEngineException e) {
                // A late write of the old tenant came in between; try again
                return false;
            }
        });

        long docsBeforeRestart = countDocs(client, sinkIndex);

        try (SignalsTenant tenant = new SignalsTenant(tenantName, client, clusterService, nodeEnvironment, scriptService, xContentRegistry,
                internalAuthTokenProvider, new SignalsSettings(settings), null, diagnosticContext, Mockito.mock(ThreadPool.class),
                trustManagerRegistry, httpProxyHostRegistry, featureService)) {
            tenant.init();

            Awaitility.await().until(() -> tenant.runsWatchLocally(watchId));
            Awaitility.await("watch is executed again after restart").atMost(Duration.ofSeconds(20))
                    .until(() -> countDocs(client, sinkIndex) > docsBeforeRestart);

            DocNode stateAfterRestart = DocNode
                    .wrap(privilegedConfigClient.get(new GetRequest(triggerStateIndex, triggerStateId)).actionGet().getSourceAsMap());
            Assert.assertEquals("Trigger state must belong to the local node: " + stateAfterRestart, nodeEnvironment.nodeId(),
                    stateAfterRestart.getAsString("node"));
        }
    }

    private static long countDocs(Client client, String index) {
        try {
            client.admin().indices().prepareRefresh(index).get();
            SearchResponse searchResponse = client.search(new SearchRequest(index)).actionGet();

            try {
                return searchResponse.getHits().getTotalHits().value();
            } finally {
                searchResponse.decRef();
            }
        } catch (IndexNotFoundException e) {
            return 0;
        }
    }

    private static String findTriggerStateId(Client client, String triggerStateIndex, String tenantName, String watchId) {
        client.admin().indices().prepareRefresh(triggerStateIndex).get();
        SearchResponse searchResponse = client.search(new SearchRequest(triggerStateIndex).source(new SearchSourceBuilder().size(1000)))
                .actionGet();

        try {
            for (SearchHit hit : searchResponse.getHits().getHits()) {
                if (hit.getId().startsWith(tenantName) && hit.getId().contains(watchId + "___")) {
                    return hit.getId();
                }
            }
        } finally {
            searchResponse.decRef();
        }

        throw new AssertionError("No trigger state found for " + tenantName + "/" + watchId + " in " + triggerStateIndex);
    }

    @Test
    public void shouldInitWatchWhichUsesTruststoreDuringStartupTime() throws Throwable {

        String tenantName = "test_tenant";
        String watchId = "tls_execution_test";

        try (MockWebserviceProvider webhookProvider = new MockWebserviceProvider.Builder("/tls_endpoint").ssl(true).clientAuth(false).build()) {
            Client client = cluster.getInternalNodeClient();
            webhookProvider.uploadMockServerCertificateAsTruststore(cluster, USER_CERTIFICATE, UPLOADED_TRUSTSTORE_ID);

            Watch watch = new WatchBuilder(watchId).atMsInterval(100).search("testsource").query("{\"match_all\" : {} }").as("testsearch")
                .put("{\"bla\": {\"blub\": 42}}").as("teststatic").then()
                .postWebhook(webhookProvider.getUri()).truststoreId(UPLOADED_TRUSTSTORE_ID).throttledFor("0").name("send-http-request")
                .build();

            Settings settings = Settings.builder().build();
            try (SignalsTenant tenant = new SignalsTenant(tenantName, client, clusterService, nodeEnvironment, scriptService, xContentRegistry,
                internalAuthTokenProvider, new SignalsSettings(settings), null, diagnosticContext, Mockito.mock(ThreadPool.class),
                trustManagerRegistry, httpProxyHostRegistry, featureService)) {
                tenant.init();

                tenant.addWatch(watch, UHURA, STRICT);

                Awaitility.await().until(() -> tenant.getLocalWatchCount() != 0);
                Assert.assertEquals(1, tenant.getLocalWatchCount());
                Assert.assertTrue(tenant.runsWatchLocally(watchId));

                Awaitility.await().until(() -> webhookProvider.getRequestCount() > 0);
            }

            Thread.sleep(1000);
            log.debug("Current number of webhook requests " + webhookProvider.getRequestCount());
            final int requestCountBeforeSecondClusterStart = webhookProvider.getRequestCount();

            try (SignalsTenant tenant = new SignalsTenant(tenantName, client, clusterService, nodeEnvironment, scriptService, xContentRegistry,
                internalAuthTokenProvider, new SignalsSettings(settings), null, diagnosticContext, Mockito.mock(ThreadPool.class),
                trustManagerRegistry, httpProxyHostRegistry, featureService)) {
                tenant.init();
                Awaitility.await().until(() -> tenant.getLocalWatchCount() != 0);
                Assert.assertEquals(1, tenant.getLocalWatchCount());
                Assert.assertTrue(tenant.runsWatchLocally(watchId));

                Awaitility.await().until(() -> webhookProvider.getRequestCount() > requestCountBeforeSecondClusterStart);
                log.debug("Current number of webhook requests " + webhookProvider.getRequestCount());
            }
        }
    }

    static {
        ActionHandler.factoryRegistry.add(new SleepAction.Factory());
    }

    static class SleepAction extends ActionHandler {

        private Duration duration;

        SleepAction(Duration duration) {
            this.duration = duration;
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.field("duration", DurationFormat.INSTANCE.format(duration));
            return builder;
        }

        @Override
        public ActionExecutionResult execute(WatchExecutionContext ctx) throws ActionExecutionException {
            try {
                Thread.sleep(duration.toMillis());
            } catch (InterruptedException e) {
            }

            return new ActionExecutionResult("zzz");
        }

        @Override
        public String getType() {
            return "sleep";
        }

        public static class Factory extends ActionHandler.Factory<SleepAction> {
            public Factory() {
                super("sleep");
            }

            @Override
            protected SleepAction create(WatchInitializationService watchInitService, ValidatingDocNode vJsonNode, ValidationErrors validationErrors)
                    throws ConfigValidationException {

                return new SleepAction(vJsonNode.get("duration").asDuration());
            }
        }
    }

}
