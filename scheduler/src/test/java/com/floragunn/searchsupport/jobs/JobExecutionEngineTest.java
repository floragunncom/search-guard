/*
 * Copyright 2020-2026 floragunn GmbH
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

package com.floragunn.searchsupport.jobs;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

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
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.node.PluginAwareNode;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.xcontent.XContentType;
import org.junit.ClassRule;
import org.junit.Ignore;
import org.junit.Test;
import org.quartz.DisallowConcurrentExecution;
import org.quartz.Job;
import org.quartz.JobExecutionContext;
import org.quartz.JobExecutionException;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;
import org.quartz.listeners.JobListenerSupport;
import org.quartz.spi.JobFactory;
import org.quartz.spi.TriggerFiredBundle;

import com.floragunn.codova.documents.DocNode;
import com.floragunn.searchsupport.jobs.actions.SchedulerConfigUpdateAction;
import com.floragunn.searchsupport.jobs.cluster.NodeNameComparator;
import com.floragunn.searchsupport.jobs.config.DefaultJobConfig;
import com.floragunn.searchsupport.jobs.config.IndexJobConfigSource;
import com.floragunn.searchsupport.jobs.core.IndexJobStateStore;

import net.jcip.annotations.NotThreadSafe;

@NotThreadSafe
public class JobExecutionEngineTest {
    private static final Logger log = LogManager.getLogger(JobExecutionEngineTest.class);

    @ClassRule
    public static LocalCluster cluster = new LocalCluster.Builder().singleNode().sslEnabled().nodeSettings("searchguard.unsupported.load_static_resources", false).build();

    @Test
    public void emptyNodeFilterTest() throws Exception {

        String test = "empty_node_filter";
        String jobConfigIndex = "test_job_config_" + test;

        Scheduler scheduler = null;

        try {
            Client tc = cluster.getInternalClient();
            String jobConfig = createIntervalJobConfig(1, "emptyNodeFilterTest", "100ms");

            tc.index(new IndexRequest(jobConfigIndex).setRefreshPolicy(RefreshPolicy.IMMEDIATE).source(jobConfig, XContentType.JSON)).actionGet();

            PluginAwareNode node = cluster.node();

            ClusterService clusterService = node.injector().getInstance(ClusterService.class);
            NodeEnvironment nodeEnvironment = node.injector().getInstance(NodeEnvironment.class);

            scheduler = new SchedulerBuilder<DefaultJobConfig>().client(tc).name("test_" + test).nodeFilter("node_group_1:xxx")
                    .configIndex(jobConfigIndex).jobConfigFactory(new ConstantHashJobConfig.Factory(TestJob.class)).distributed(clusterService, nodeEnvironment)
                    .nodeComparator(new NodeNameComparator(clusterService)).build();

            scheduler.start();

            Thread.sleep(3 * 1000);

            int count = TestJob.getCounter("emptyNodeFilterTest");

            assertEquals(0, count);

        } finally {
            if (scheduler != null) {
                scheduler.shutdown();
            }
        }
    }
    

    /**
     * This test will create a trigger in a scheduler instance and verify that the execution of the trigger causes the startTime attribute to be properly written.
     * Afterwards, it will simulate a fail-over by stopping the scheduler and starting a new scheduler instance. Then, the new scheduler instance needs to properly
     * pick up the old startTime and follow the same rhythm.
     */
    @Test
    public void intervalTriggerStartTime() throws Exception {
        String test = "interval_trigger_start_time";
        String jobConfigIndex = "test_job_config_" + test;

        Scheduler scheduler = null;
        Client client = cluster.getInternalClient();
        
        try {
            String jobConfig = createIntervalJobConfig(1, "intervalTriggerStartTime", "100ms");

            client.index(new IndexRequest(jobConfigIndex).setRefreshPolicy(RefreshPolicy.IMMEDIATE).source(jobConfig, XContentType.JSON)).actionGet();

            PluginAwareNode node = cluster.node();

            ClusterService clusterService = node.injector().getInstance(ClusterService.class);
            NodeEnvironment nodeEnvironment = node.injector().getInstance(NodeEnvironment.class);

            scheduler = new SchedulerBuilder<DefaultJobConfig>().client(client).name("test_" + test)
                    .configIndex(jobConfigIndex).jobConfigFactory(new ConstantHashJobConfig.Factory(TestJob.class)).distributed(clusterService, nodeEnvironment)
                    .nodeComparator(new NodeNameComparator(clusterService)).build();

            scheduler.start();

            Thread.sleep(2 * 1000);

           SearchHit hit = awaitFirstTriggerState(client, "test_job_config_interval_trigger_start_time_trigger_state");
           DocNode hitSource = DocNode.wrap(hit.getSourceAsMap());
           
           assertNotNull(hitSource + " must contain startTime attr", hitSource.get("startTime"));
               
           long startTime = hitSource.getNumber("startTime").longValue();
           long nextFireTime = hitSource.getNumber("nextFireTime").longValue();
           long timesTriggered =  hitSource.getNumber("timesTriggered").longValue();
           
           assertEquals("relationship between startTime " + startTime + ", nextFireTime" + nextFireTime + ", and timesTriggered " + timesTriggered, nextFireTime, startTime + 100 * timesTriggered);
           
           scheduler.shutdown();
           
           scheduler = new SchedulerBuilder<DefaultJobConfig>().client(client).name("test_" + test)
                   .configIndex(jobConfigIndex).jobConfigFactory(new ConstantHashJobConfig.Factory(TestJob.class)).distributed(clusterService, nodeEnvironment)
                   .nodeComparator(new NodeNameComparator(clusterService)).build();

           scheduler.start();

           // Poll until the restarted scheduler has fired the job at least once more, instead of a fixed 2s sleep.
           // On a loaded CI machine the new scheduler can take longer than 2s to pick up and fire the job, which made
           // the assertNotEquals below flaky ("Job was triggered. Actual: <n>"). Returns the parsed source directly
           // because SearchHit.getSourceAsMap() may only be called once per hit.
           hitSource = awaitTriggeredMoreThan(client, "test_job_config_interval_trigger_start_time_trigger_state", timesTriggered);

           long startTime2 = hitSource.getNumber("startTime").longValue();
           long nextFireTime2 = hitSource.getNumber("nextFireTime").longValue();
           long timesTriggered2 =  hitSource.getNumber("timesTriggered").longValue();

           assertNotEquals("Job was triggered", timesTriggered, timesTriggered2);

           assertEquals("startTime must have been preserved over scheduler restart", startTime, startTime2);
           
           assertEquals("relationship between startTime " + startTime2 + ", nextFireTime" + nextFireTime2 + ", and timesTriggered " + timesTriggered2, nextFireTime2, startTime2 + 100 * timesTriggered2);
           
            
        } finally {
            if (scheduler != null) {
                scheduler.shutdown();
            }
        }
    }

    /**
     * Simulates a node that was killed while a job was executing: the trigger state document is left in state EXECUTING, carrying the id of
     * the local node. As the node id persists over restarts, a newly started scheduler on the same node must not assume that the job is
     * still executing locally; it must reset the trigger and resume executing the job.
     */
    @Test
    public void staleExecutingTriggerOfLocalNodeIsResetOnStart() throws Exception {
        String test = "stale_executing_trigger";
        String jobConfigIndex = "test_job_config_" + test;
        String triggerStateIndex = jobConfigIndex + "_trigger_state";

        Scheduler scheduler = null;
        Client client = cluster.getInternalClient();

        try {
            String jobConfig = createIntervalJobConfig(1, "staleExecutingTrigger", "100ms");

            client.index(new IndexRequest(jobConfigIndex).setRefreshPolicy(RefreshPolicy.IMMEDIATE).source(jobConfig, XContentType.JSON)).actionGet();

            PluginAwareNode node = cluster.node();

            ClusterService clusterService = node.injector().getInstance(ClusterService.class);
            NodeEnvironment nodeEnvironment = node.injector().getInstance(NodeEnvironment.class);

            scheduler = new SchedulerBuilder<DefaultJobConfig>().client(client).name("test_" + test).configIndex(jobConfigIndex)
                    .jobConfigFactory(new ConstantHashJobConfig.Factory(TestJob.class)).distributed(clusterService, nodeEnvironment)
                    .nodeComparator(new NodeNameComparator(clusterService)).build();

            scheduler.start();

            // Executions are counted by TestJob, as the trigger state in the index is written asynchronously and might lag behind
            int executionsBeforeTest = TestJob.getCounter("staleExecutingTrigger");
            Awaitility.await("job is executed").until(() -> TestJob.getCounter("staleExecutingTrigger") > executionsBeforeTest);
            String triggerStateId = awaitFirstTriggerState(client, triggerStateIndex).getId();

            scheduler.shutdown(true);
            scheduler = null;

            plantStaleExecutingState(client, triggerStateIndex, triggerStateId, nodeEnvironment.nodeId(), null);
            int executionsBeforeRestart = TestJob.getCounter("staleExecutingTrigger");

            scheduler = new SchedulerBuilder<DefaultJobConfig>().client(client).name("test_" + test).configIndex(jobConfigIndex)
                    .jobConfigFactory(new ConstantHashJobConfig.Factory(TestJob.class)).distributed(clusterService, nodeEnvironment)
                    .nodeComparator(new NodeNameComparator(clusterService)).build();

            scheduler.start();

            Awaitility.await("job is executed again after restart").until(() -> TestJob.getCounter("staleExecutingTrigger") > executionsBeforeRestart);
        } finally {
            if (scheduler != null) {
                scheduler.shutdown();
            }
        }
    }

    /**
     * Like {@link #staleExecutingTriggerOfLocalNodeIsResetOnStart()}, but with an interval so long that the job does not run again during
     * the test. Thus, the trigger state in the index can only lose the stale EXECUTING state if the reset itself writes it.
     */
    @Test
    public void staleExecutingTriggerOfLocalNodeIsResetInIndexOnStart() throws Exception {
        String test = "stale_executing_trigger_index";
        String jobConfigIndex = "test_job_config_" + test;
        String triggerStateIndex = jobConfigIndex + "_trigger_state";

        Scheduler scheduler = null;
        Client client = cluster.getInternalClient();

        try {
            String jobConfig = createIntervalJobConfig(1, "staleExecutingTriggerIndex", "1h");

            client.index(new IndexRequest(jobConfigIndex).setRefreshPolicy(RefreshPolicy.IMMEDIATE).source(jobConfig, XContentType.JSON)).actionGet();

            PluginAwareNode node = cluster.node();

            ClusterService clusterService = node.injector().getInstance(ClusterService.class);
            NodeEnvironment nodeEnvironment = node.injector().getInstance(NodeEnvironment.class);

            scheduler = new SchedulerBuilder<DefaultJobConfig>().client(client).name("test_" + test).configIndex(jobConfigIndex)
                    .jobConfigFactory(new ConstantHashJobConfig.Factory(TestJob.class)).distributed(clusterService, nodeEnvironment)
                    .nodeComparator(new NodeNameComparator(clusterService)).build();

            scheduler.start();

            // The first execution happens right away; afterwards, the job is not due for an hour. Executions are counted by TestJob, as
            // the trigger state in the index is written asynchronously and might lag behind.
            int executionsBeforeTest = TestJob.getCounter("staleExecutingTriggerIndex");
            Awaitility.await("job is executed").until(() -> TestJob.getCounter("staleExecutingTriggerIndex") > executionsBeforeTest);
            String triggerStateId = awaitFirstTriggerState(client, triggerStateIndex).getId();

            scheduler.shutdown(true);
            scheduler = null;

            // The persisted state might be a stale one, which would make the job due right away. Thus, the next fire time is set explicitly.
            plantStaleExecutingState(client, triggerStateIndex, triggerStateId, nodeEnvironment.nodeId(),
                    System.currentTimeMillis() + 60 * 60 * 1000);
            int executionsBeforeRestart = TestJob.getCounter("staleExecutingTriggerIndex");

            scheduler = new SchedulerBuilder<DefaultJobConfig>().client(client).name("test_" + test).configIndex(jobConfigIndex)
                    .jobConfigFactory(new ConstantHashJobConfig.Factory(TestJob.class)).distributed(clusterService, nodeEnvironment)
                    .nodeComparator(new NodeNameComparator(clusterService)).build();

            scheduler.start();

            awaitTriggerState(client, triggerStateIndex, triggerStateId, "WAITING");

            assertEquals("Job must not have been executed again", executionsBeforeRestart, TestJob.getCounter("staleExecutingTriggerIndex"));
        } finally {
            if (scheduler != null) {
                scheduler.shutdown();
            }
        }
    }

    /**
     * When a node starts, the job store is reinitialized several times in quick succession because of cluster changes. The trigger state
     * is read using a search, which might not yet see the write that reset a stale EXECUTING state during the first initialization. Thus, a
     * reinitialization must reset a stale EXECUTING state as well, if the trigger is not actually executing on the local node.
     */
    @Test
    public void staleExecutingTriggerOfLocalNodeIsResetOnReinit() throws Exception {
        String test = "stale_executing_trigger_reinit";
        String jobConfigIndex = "test_job_config_" + test;
        String triggerStateIndex = jobConfigIndex + "_trigger_state";

        Scheduler scheduler = null;
        Client client = cluster.getInternalClient();

        try {
            String jobConfig = createIntervalJobConfig(1, "staleExecutingTriggerReinit", "1h");

            client.index(new IndexRequest(jobConfigIndex).setRefreshPolicy(RefreshPolicy.IMMEDIATE).source(jobConfig, XContentType.JSON)).actionGet();

            PluginAwareNode node = cluster.node();

            ClusterService clusterService = node.injector().getInstance(ClusterService.class);
            NodeEnvironment nodeEnvironment = node.injector().getInstance(NodeEnvironment.class);

            scheduler = new SchedulerBuilder<DefaultJobConfig>().client(client).name("test_" + test).configIndex(jobConfigIndex)
                    .jobConfigFactory(new ConstantHashJobConfig.Factory(TestJob.class)).distributed(clusterService, nodeEnvironment)
                    .nodeComparator(new NodeNameComparator(clusterService)).build();

            scheduler.start();

            // The first execution happens right away; afterwards, the job is not due for an hour
            int executionsBeforeTest = TestJob.getCounter("staleExecutingTriggerReinit");
            Awaitility.await("job is executed").until(() -> TestJob.getCounter("staleExecutingTriggerReinit") > executionsBeforeTest);
            String triggerStateId = awaitFirstTriggerState(client, triggerStateIndex).getId();

            plantStaleExecutingState(client, triggerStateIndex, triggerStateId, nodeEnvironment.nodeId(),
                    System.currentTimeMillis() + 60 * 60 * 1000);
            int executionsBeforeReinit = TestJob.getCounter("staleExecutingTriggerReinit");

            IndexJobStateStore.getInstanceBySchedulerName(nodeEnvironment.nodeId(), "test_" + test).clusterConfigChanged(null);

            awaitTriggerState(client, triggerStateIndex, triggerStateId, "WAITING");

            assertEquals("Job must not have been executed again", executionsBeforeReinit, TestJob.getCounter("staleExecutingTriggerReinit"));
        } finally {
            if (scheduler != null) {
                scheduler.shutdown();
            }
        }
    }

    /**
     * Quartz does not report the completion of a job to the job store if a job listener fails after the job was executed. Without further
     * measures, the trigger would remain in the state EXECUTING and a job with disallowed concurrent execution would remain blocked.
     */
    @Test
    public void jobIsNotBlockedAfterFailingJobListener() throws Exception {
        String test = "failing_job_listener";
        String jobConfigIndex = "test_job_config_" + test;

        Scheduler scheduler = null;
        Client client = cluster.getInternalClient();

        try {
            String jobConfig = createIntervalJobConfig(1, "failingJobListener", "100ms");

            client.index(new IndexRequest(jobConfigIndex).setRefreshPolicy(RefreshPolicy.IMMEDIATE).source(jobConfig, XContentType.JSON)).actionGet();

            PluginAwareNode node = cluster.node();

            ClusterService clusterService = node.injector().getInstance(ClusterService.class);
            NodeEnvironment nodeEnvironment = node.injector().getInstance(NodeEnvironment.class);

            scheduler = new SchedulerBuilder<DefaultJobConfig>().client(client).name("test_" + test).configIndex(jobConfigIndex)
                    .jobConfigFactory(new ConstantHashJobConfig.Factory(NonConcurrentTestJob.class)).distributed(clusterService, nodeEnvironment)
                    .nodeComparator(new NodeNameComparator(clusterService)).build();

            AtomicBoolean listenerFailed = new AtomicBoolean();

            scheduler.getListenerManager().addJobListener(new JobListenerSupport() {
                @Override
                public String getName() {
                    return "failing_listener";
                }

                @Override
                public void jobWasExecuted(JobExecutionContext context, JobExecutionException jobException) {
                    if (listenerFailed.compareAndSet(false, true)) {
                        throw new RuntimeException("Failing job listener");
                    }
                }
            });

            int executionsBeforeTest = TestJob.getCounter("failingJobListener");

            scheduler.start();

            Awaitility.await("job listener failed").untilTrue(listenerFailed);
            Awaitility.await("job is executed again").until(() -> TestJob.getCounter("failingJobListener") >= executionsBeforeTest + 2);
        } finally {
            if (scheduler != null) {
                scheduler.shutdown();
            }
        }
    }

    @Test
    public void locallyExecutingJobsAreTracked() throws Exception {
        String test = "locally_executing_jobs";
        String jobConfigIndex = "test_job_config_" + test;

        Scheduler scheduler = null;
        Client client = cluster.getInternalClient();

        try {
            String jobConfig = createIntervalJobConfig(1, "locallyExecutingJobs", 3000, "1h");

            client.index(new IndexRequest(jobConfigIndex).setRefreshPolicy(RefreshPolicy.IMMEDIATE).source(jobConfig, XContentType.JSON)).actionGet();

            PluginAwareNode node = cluster.node();

            ClusterService clusterService = node.injector().getInstance(ClusterService.class);
            NodeEnvironment nodeEnvironment = node.injector().getInstance(NodeEnvironment.class);

            scheduler = new SchedulerBuilder<DefaultJobConfig>().client(client).name("test_" + test).configIndex(jobConfigIndex)
                    .jobConfigFactory(new ConstantHashJobConfig.Factory(TestJob.class)).distributed(clusterService, nodeEnvironment)
                    .nodeComparator(new NodeNameComparator(clusterService)).build();

            int executionsBeforeTest = TestJob.getCounter("locallyExecutingJobs");

            scheduler.start();

            IndexJobStateStore<?> jobStore = IndexJobStateStore.getInstanceBySchedulerName(nodeEnvironment.nodeId(), "test_" + test);

            // The job sleeps for 3 seconds after it has been counted
            Awaitility.await("job is executing").until(() -> TestJob.getCounter("locallyExecutingJobs") > executionsBeforeTest);

            List<IndexJobStateStore.LocallyExecutingJob> executingJobs = jobStore.getLocallyExecutingJobs();
            assertEquals(executingJobs.toString(), 1, executingJobs.size());
            assertTrue(executingJobs.toString(), executingJobs.get(0).threadName().startsWith("test_" + test + "/worker_"));

            Awaitility.await("job is finished").until(() -> jobStore.getLocallyExecutingJobs().isEmpty());
        } finally {
            if (scheduler != null) {
                scheduler.shutdown();
            }
        }
    }

    /**
     * Overwrites the trigger state with the state a node leaves behind when it is killed while executing the job: EXECUTING, carrying the
     * given node id.
     *
     * @param nextFireTime if not null, the next fire time to persist; otherwise, the persisted next fire time is kept.
     *
     * The trigger state is written asynchronously, so writes of the scheduler that was shut down before might still be in flight. Thus,
     * the state is only overwritten if it was not changed between reading and writing it.
     */
    private static void plantStaleExecutingState(Client client, String index, String id, String nodeId, Long nextFireTime) {
        Awaitility.await("stale EXECUTING state is planted").until(() -> {
            GetResponse getResponse = client.get(new GetRequest(index, id)).actionGet();
            DocNode staleState = DocNode.wrap(getResponse.getSourceAsMap()).with("state", "EXECUTING").with("node", nodeId);

            if (nextFireTime != null) {
                staleState = staleState.with("nextFireTime", nextFireTime);
            }

            try {
                client.index(new IndexRequest(index).id(id).setIfSeqNo(getResponse.getSeqNo()).setIfPrimaryTerm(getResponse.getPrimaryTerm())
                        .setRefreshPolicy(RefreshPolicy.IMMEDIATE).source(staleState.toJsonString(), XContentType.JSON)).actionGet();
                return true;
            } catch (VersionConflictEngineException e) {
                // A late write of the old scheduler came in between; try again
                return false;
            }
        });
    }

    private static DocNode awaitTriggerState(Client client, String index, String id, String expectedState) {
        AtomicReference<DocNode> lastState = new AtomicReference<>();

        Awaitility.await("trigger state becomes " + expectedState).until(() -> {
            lastState.set(DocNode.wrap(client.get(new GetRequest(index, id)).actionGet().getSourceAsMap()));
            return expectedState.equals(lastState.get().getAsString("state"));
        });

        return lastState.get();
    }

    /**
     * The trigger state documents are written asynchronously by the scheduler and only become visible to search after an index refresh. Polling
     * here - instead of relying on a fixed sleep followed by a single unchecked {@code getAt(0)} - makes the test robust against a slow scheduler
     * startup or a delayed refresh on a loaded CI machine, which previously caused a flaky ArrayIndexOutOfBoundsException.
     */
    private static SearchHit awaitFirstTriggerState(Client client, String index) throws Exception {
        long deadline = System.currentTimeMillis() + 30_000;
        Exception lastException = null;

        do {
            try {
                client.admin().indices().prepareRefresh(index).get();

                SearchResponse searchResponse = client.search(new SearchRequest(index)).actionGet();

                if (searchResponse.getHits().getHits().length > 0) {
                    return searchResponse.getHits().getAt(0);
                }
            } catch (IndexNotFoundException e) {
                // The scheduler has not written any trigger state yet, so the index does not exist. Keep waiting.
                lastException = e;
            }

            Thread.sleep(100);
        } while (System.currentTimeMillis() < deadline);

        throw new AssertionError("No trigger state document appeared in index " + index + " within timeout", lastException);
    }

    /**
     * Polls the trigger state document until timesTriggered exceeds {@code previousTimesTriggered} - i.e. the (restarted)
     * scheduler has fired the job at least once more. Replacing a fixed sleep with polling makes the fail-over assertion
     * robust against a slow scheduler startup on a loaded CI machine.
     */
    private static DocNode awaitTriggeredMoreThan(Client client, String index, long previousTimesTriggered) throws Exception {
        long deadline = System.currentTimeMillis() + 30_000;
        DocNode lastSource = null;

        do {
            try {
                client.admin().indices().prepareRefresh(index).get();

                SearchResponse searchResponse = client.search(new SearchRequest(index)).actionGet();
                SearchHit[] hits = searchResponse.getHits().getHits();

                if (hits.length > 0) {
                    // getSourceAsMap() may only be called once per SearchHit (ES asserts this), so parse here and
                    // return the DocNode; the caller uses it directly instead of calling getSourceAsMap() again.
                    lastSource = DocNode.wrap(hits[0].getSourceAsMap());
                    Number timesTriggered = lastSource.getNumber("timesTriggered");

                    if (timesTriggered != null && timesTriggered.longValue() > previousTimesTriggered) {
                        return lastSource;
                    }
                }
            } catch (IndexNotFoundException e) {
                // The scheduler has not written any trigger state yet, so the index does not exist. Keep waiting.
            }

            Thread.sleep(100);
        } while (System.currentTimeMillis() < deadline);

        throw new AssertionError("Job was not triggered again after scheduler restart within timeout (previousTimesTriggered="
                + previousTimesTriggered + ", lastSource=" + lastSource + ")");
    }

    /**
     * A change of the job distribution reinitializes the job store. If a trigger that was acquired before fires while the job store is
     * being reinitialized, the job store does not know the job of the trigger any more and persists the trigger state DELETED, although the
     * job still exists. A job store that loads this state afterwards must not treat the trigger as deleted: it must go on executing the job.
     */
    @Test
    public void triggerFiredDuringReinitIsNotStrandedAsDeleted() throws Exception {
        String test = "trigger_fired_during_reinit";
        String schedulerName = "test_" + test;
        String jobConfigIndex = "test_job_config_" + test;
        String triggerStateIndex = jobConfigIndex + "_trigger_state";

        Scheduler scheduler = null;
        Client client = cluster.getInternalClient();
        // Loading the job config needs this monitor. The test holds it to keep the reinitialization of the job store from completing.
        Object jobConfigLoadGate = new Object();

        try {
            String jobConfig = createIntervalJobConfig(1, null, "2s");

            client.index(new IndexRequest(jobConfigIndex).setRefreshPolicy(RefreshPolicy.IMMEDIATE).source(jobConfig, XContentType.JSON)).actionGet();

            PluginAwareNode node = cluster.node();

            ClusterService clusterService = node.injector().getInstance(ClusterService.class);
            NodeEnvironment nodeEnvironment = node.injector().getInstance(NodeEnvironment.class);

            ConstantHashJobConfig.Factory jobConfigFactory = new ConstantHashJobConfig.Factory(NonConcurrentTestJob.class);
            IndexJobConfigSource<DefaultJobConfig> indexJobConfigSource = new IndexJobConfigSource<>(jobConfigIndex, client, jobConfigFactory, null);
            Iterable<DefaultJobConfig> gatedJobConfigSource = () -> {
                synchronized (jobConfigLoadGate) {
                    return indexJobConfigSource.iterator();
                }
            };

            scheduler = new SchedulerBuilder<DefaultJobConfig>().client(client).name(schedulerName).configIndex(jobConfigIndex)
                    .jobConfigSource(gatedJobConfigSource).jobConfigFactory(jobConfigFactory).distributed(clusterService, nodeEnvironment)
                    .nodeComparator(new NodeNameComparator(clusterService)).build();

            scheduler.start();

            String triggerStateId = awaitFirstTriggerState(client, triggerStateIndex).getId();

            // Wait until an execution has just finished, so that the next fire time is far enough in the future to let the
            // reinitialization below start before the trigger fires. The scheduler thread acquires the trigger for its next fire time
            // right after the execution has finished. The states WAITING and ACQUIRED are written almost at the same time by different
            // threads, so either can be the one which ends up in the index. Thus, accept both and give the scheduler thread a moment.
            awaitTriggerStateMatching(client, triggerStateIndex, triggerStateId, "WAITING or ACQUIRED with a fire time at least 1s ahead",
                    state -> ("WAITING".equals(state.getAsString("state")) || "ACQUIRED".equals(state.getAsString("state")))
                            && state.get("nextFireTime") instanceof Number nextFireTime
                            && nextFireTime.longValue() > System.currentTimeMillis() + 1000);
            Thread.sleep(200);

            long timesTriggered;

            // Reinitialize the job store, as a change of the job distribution does, and keep the reinitialization from completing. The
            // trigger then fires into a job store which has already dropped all jobs.
            synchronized (jobConfigLoadGate) {
                IndexJobStateStore.getInstanceBySchedulerName(nodeEnvironment.nodeId(), schedulerName).clusterConfigChanged(null);

                DocNode deletedState = awaitTriggerStateMatching(client, triggerStateIndex, triggerStateId, "DELETED",
                        state -> "DELETED".equals(state.getAsString("state")));
                timesTriggered = deletedState.getNumber("timesTriggered").longValue();

                // The reinitialization reads the trigger states using a search, so make sure that the search finds the state DELETED
                client.admin().indices().prepareRefresh(triggerStateIndex).get();
            }

            awaitTriggeredMoreThan(client, triggerStateIndex, timesTriggered);
        } finally {
            if (scheduler != null) {
                scheduler.shutdown();
            }
        }
    }

    /**
     * Polls the trigger state document with the given id using a realtime get until it matches the given condition.
     */
    private static DocNode awaitTriggerStateMatching(Client client, String index, String id, String description, Predicate<DocNode> condition)
            throws Exception {
        long deadline = System.currentTimeMillis() + 30_000;
        DocNode lastState = null;

        do {
            lastState = DocNode.wrap(client.get(new GetRequest(index, id)).actionGet().getSourceAsMap());

            if (condition.test(lastState)) {
                return lastState;
            }

            Thread.sleep(50);
        } while (System.currentTimeMillis() < deadline);

        throw new AssertionError("Trigger state " + index + "/" + id + " did not become " + description + " within timeout; last state: " + lastState);
    }

    @Ignore("Only for manual testing")
    @Test
    public void overCapacity() throws Exception {
        String test = "over_capacity";
        String jobConfigIndex = "test_job_config_" + test;

        Scheduler scheduler = null;
        
        JobFactory jobFactory = new JobFactory() {
            
            @Override
            public Job newJob(TriggerFiredBundle bundle, Scheduler scheduler) throws SchedulerException {
                return new LoggingTestJob();
            }
        };

        try {
            Client client = cluster.getInternalClient();
            client.index(new IndexRequest(jobConfigIndex).setRefreshPolicy(RefreshPolicy.IMMEDIATE).id("job1").source(createIntervalJobConfig(1, "job1", "5000ms"), XContentType.JSON)).actionGet();
            client.index(new IndexRequest(jobConfigIndex).setRefreshPolicy(RefreshPolicy.IMMEDIATE).id("job2").source(createIntervalJobConfig(1, "job2", "5000ms"), XContentType.JSON)).actionGet();
            client.index(new IndexRequest(jobConfigIndex).setRefreshPolicy(RefreshPolicy.IMMEDIATE).id("job3").source(createIntervalJobConfig(1, "job3", "5000ms"), XContentType.JSON)).actionGet();
            client.index(new IndexRequest(jobConfigIndex).setRefreshPolicy(RefreshPolicy.IMMEDIATE).id("job4").source(createIntervalJobConfig(1, "job4", "5000ms"), XContentType.JSON)).actionGet();
            client.index(new IndexRequest(jobConfigIndex).setRefreshPolicy(RefreshPolicy.IMMEDIATE).id("job5").source(createIntervalJobConfig(1, "job5", "5000ms"), XContentType.JSON)).actionGet();


            PluginAwareNode node = cluster.node();

            ClusterService clusterService = node.injector().getInstance(ClusterService.class);
            NodeEnvironment nodeEnvironment = node.injector().getInstance(NodeEnvironment.class);

            scheduler = new SchedulerBuilder<DefaultJobConfig>().client(client).name("test_" + test).misfireThreshold(2000).maxThreads(1)
                    .configIndex(jobConfigIndex).jobConfigFactory(new ConstantHashJobConfig.Factory(TestJob.class)).jobFactory(jobFactory).distributed(clusterService, nodeEnvironment)
                    .nodeComparator(new NodeNameComparator(clusterService)).build();

            scheduler.start();

            Thread.sleep(30 * 1000);

            int count = TestJob.getCounter("emptyNodeFilterTest");

            assertEquals(0, count);

        } finally {
            if (scheduler != null) {
                scheduler.shutdown();
            }
        }
    }

    @Ignore("TODO why is this ignored?")
    @Test
    public void configUpdateTest() throws Exception {

        String test = "config_update";
        String jobConfigIndex = "test_job_config_" + test;

        Scheduler scheduler = null;

        try {
            Client tc = cluster.getInternalClient();
            String jobConfig = createIntervalJobConfig(1, "basic", "1200ms");

            tc.index(new IndexRequest(jobConfigIndex).setRefreshPolicy(RefreshPolicy.IMMEDIATE).source(jobConfig, XContentType.JSON)).actionGet();

            PluginAwareNode node = cluster.node();

            ClusterService clusterService = node.injector().getInstance(ClusterService.class);
            NodeEnvironment nodeEnvironment = node.injector().getInstance(NodeEnvironment.class);

            scheduler = new SchedulerBuilder<DefaultJobConfig>().client(tc).name("test_" + test).configIndex(jobConfigIndex)
                    .jobConfigFactory(new ConstantHashJobConfig.Factory(TestJob.class)).distributed(clusterService, nodeEnvironment)
                    .nodeComparator(new NodeNameComparator(clusterService)).build();

            scheduler.start();

            Thread.sleep(500);

            jobConfig = createIntervalJobConfig(1, "late", "100ms");
            tc.index(new IndexRequest(jobConfigIndex).setRefreshPolicy(RefreshPolicy.IMMEDIATE).source(jobConfig, XContentType.JSON)).actionGet();
            SchedulerConfigUpdateAction.send(tc, scheduler.getSchedulerName());

            Thread.sleep(3 * 1000);

            int count = TestJob.getCounter("late");

            assertTrue("count is " + count, count >= 1);

        } finally {
            if (scheduler != null) {
                scheduler.shutdown();
            }
        }
    }

    @Ignore("TODO why is this ignored?")
    @Test
    public void triggerUpdateTest() throws Exception {
        Client tc = cluster.getInternalClient();

        String jobConfig = createCronJobConfig(1, "basic", null, "*/1 * * * * ?");

        tc.index(new IndexRequest("testjobconfig").id("trigger_update_test_job").setRefreshPolicy(RefreshPolicy.IMMEDIATE).source(jobConfig,
                XContentType.JSON)).actionGet();

        PluginAwareNode node = cluster.node();

        ClusterService clusterService = node.injector().getInstance(ClusterService.class);
        NodeEnvironment nodeEnvironment = node.injector().getInstance(NodeEnvironment.class);

        Scheduler scheduler = new SchedulerBuilder<DefaultJobConfig>().client(tc).name("test").configIndex("testjobconfig")
                .nodeFilter("node_index:1").jobConfigFactory(new ConstantHashJobConfig.Factory(TestJob.class)).distributed(clusterService, nodeEnvironment)
                .nodeComparator(new NodeNameComparator(clusterService)).build();

        scheduler.start();

        Thread.sleep(3 * 1000);

        int count1 = TestJob.getCounter("basic");

        jobConfig = createCronJobConfig(1, "basic", null, "* * * * * ?");
        tc.index(new IndexRequest("testjobconfig").id("trigger_update_test_job").setRefreshPolicy(RefreshPolicy.IMMEDIATE).source(jobConfig,
                XContentType.JSON)).actionGet();
        SchedulerConfigUpdateAction.send(tc, "test");

        Thread.sleep(3 * 1000);

        int count2 = TestJob.getCounter("basic");

        //System.out.println("count1: " + count1 + "; count2: " + count2);

        assertTrue("count is " + count2, count2 > count1);


    }

    private String createIntervalJobConfig(int hash, String name, String interval) {
        return createIntervalJobConfig(hash, name, null, interval);
    }

    private String createIntervalJobConfig(int hash, String name, Integer delay, String interval) {
        StringBuilder result = new StringBuilder("{");

        result.append("\"hash\": ").append(hash).append(",");

        if (name != null) {
            result.append("\"name\": \"").append(name).append("\",");
        }

        if (delay != null) {
            result.append("\"delay\": ").append(delay).append(",");
        }

        result.append("\"trigger\": {\"schedule\": {\"interval\": ");

        result.append("\"").append(interval).append("\"");

        result.append("}}}");

        return result.toString();
    }

    private String createCronJobConfig(int hash, String name, Integer delay, String... cronSchedule) {
        StringBuilder result = new StringBuilder("{");

        result.append("\"hash\": ").append(hash).append(",");

        if (name != null) {
            result.append("\"name\": \"").append(name).append("\",");
        }

        if (delay != null) {
            result.append("\"delay\": ").append(delay).append(",");
        }

        result.append("\"trigger\": {\"schedule\": {\"cron\": ");

        if (cronSchedule.length == 1) {
            result.append("\"").append(cronSchedule[0]).append("\"");
        } else {
            result.append("[");
            boolean first = true;
            for (String cron : cronSchedule) {
                if (first) {
                    first = false;
                } else {
                    result.append(",");
                }
                result.append("\"").append(cron).append("\"");

            }
            result.append("]");
        }

        result.append("}}}");

        return result.toString();
    }

    public static class LoggingTestJob implements Job {

        
        @Override
        public void execute(JobExecutionContext context) throws JobExecutionException {
            try {
                log.info("execute: " + context.getJobDetail().getKey().getName() + ": scheduled: " + context.getScheduledFireTime());              
                Thread.sleep(2500);
            } catch (Exception e) {
                e.printStackTrace();
            }
        }

    }

    
    public static class TestJob implements Job {

        static Map<String, Integer> counters = new ConcurrentHashMap<>();

        @Override
        public void execute(JobExecutionContext context) throws JobExecutionException {
            String name = context.getMergedJobDataMap().getString("name");

            if (name != null) {
                incrementCounter(name);
                int maxConcurrency = incrementCounter(name + "_active_concurrent");

                if (maxConcurrency > getCounter(name + "_max_concurrency")) {
                    setCounter(name + "_max_concurrency", maxConcurrency);
                }

                log.info("JOB " + name + " #" + getCounter(name));
            }

            Number delay = (Number) context.getMergedJobDataMap().get("delay");

            if (delay != null) {
                try {
                    Thread.sleep(delay.longValue());
                } catch (InterruptedException e) {

                }
            }

            decrementCounter(name + "_active_concurrent");
        }

        static int incrementCounter(String counterName) {
            int value = getCounter(counterName) + 1;
            counters.put(counterName, value);
            return value;
        }

        static int decrementCounter(String counterName) {
            int value = getCounter(counterName) - 1;
            counters.put(counterName, value);
            return value;
        }

        static void setCounter(String counterName, int number) {
            counters.put(counterName, number);
        }

        static int getCounter(String counterName) {
            Integer value = counters.get(counterName);

            if (value == null) {
                return 0;
            } else {
                return value;
            }
        }
    }

    @DisallowConcurrentExecution
    public static class NonConcurrentTestJob extends TestJob {
        int prevMaxConcurrency = 0;

        @Override
        public void execute(JobExecutionContext context) throws JobExecutionException {
            String name = context.getMergedJobDataMap().getString("name");

            super.execute(context);

            if (name != null) {
                int maxConcurrency = getCounter(name + "_max_concurrency");

                if (maxConcurrency > prevMaxConcurrency && maxConcurrency > 1) {
                    log.error("DisallowConcurrentExecution constraint violated during last job run of " + name + " " + maxConcurrency + " ("
                            + prevMaxConcurrency + ")");
                    prevMaxConcurrency = maxConcurrency;
                }

            }

            log.info("JOB " + name + " finished");
        }

    }

}
