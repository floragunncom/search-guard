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

package com.floragunn.searchguard.authz.int_tests;

import static com.floragunn.searchguard.test.RestMatchers.isCreated;
import static com.floragunn.searchguard.test.RestMatchers.isForbidden;
import static com.floragunn.searchguard.test.RestMatchers.isOk;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

import java.io.File;
import java.util.List;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

import com.floragunn.codova.documents.DocNode;
import com.floragunn.searchguard.test.GenericRestClient;
import com.floragunn.searchguard.test.TestSgConfig;
import com.floragunn.searchguard.test.TestSgConfig.Role;
import com.floragunn.searchguard.test.helper.cluster.FileHelper;
import com.floragunn.searchguard.test.helper.cluster.LocalCluster;

/**
 * A snapshot restore with restore_over_existing replaces an index which exists and is open. Without that option, such an
 * index had to be closed or deleted before. Thus, the option requires the privilege to delete the index in addition to the
 * privileges a restore requires anyway. The same applies to data streams, which the option deletes and creates again.
 */
public class SnapshotRestoreOverExistingIntTest {

    static final String RESTORE = "/_snapshot/repo/snap/_restore?wait_for_completion=true";
    static final String RESTORE_DATA_STREAM = "/_snapshot/repo/snap_ds/_restore?wait_for_completion=true";

    static final TestSgConfig.User RESTORE_USER = new TestSgConfig.User("restore_user").roles(new Role("restore_role")
            .clusterPermissions("cluster:admin/snapshot/restore").indexPermissions("indices:admin/create", "indices:data/write/index").on("restore_*")
            .dataStreamPermissions("indices:admin/create", "indices:data/write/index").on("restore_*"));

    static final TestSgConfig.User RESTORE_AND_DELETE_USER = new TestSgConfig.User("restore_and_delete_user")
            .roles(new Role("restore_and_delete_role").clusterPermissions("cluster:admin/snapshot/restore")
                    .indexPermissions("indices:admin/create", "indices:data/write/index", "indices:admin/delete").on("restore_*")
                    .dataStreamPermissions("indices:admin/create", "indices:data/write/index", "indices:admin/delete").on("restore_*"));

    static final File REPOSITORY_PATH = FileHelper.createTempDirectory("sg_snapshot_repo");

    @ClassRule
    public static LocalCluster cluster = new LocalCluster.Builder().singleNode().sslEnabled().users(RESTORE_USER, RESTORE_AND_DELETE_USER)
            .nodeSettings("path.repo", REPOSITORY_PATH.toString()).useExternalProcessCluster().build();

    @BeforeClass
    public static void createSnapshot() throws Exception {
        try (GenericRestClient client = cluster.getAdminCertRestClient()) {
            assertThat(client.putJson("/_snapshot/repo", DocNode.of("type", "fs", "settings.location", REPOSITORY_PATH.toString())), isOk());
            assertThat(client.putJson("/restore_index/_doc/1?refresh=true", DocNode.of("state", "in_snapshot")), isCreated());
            assertThat(client.putJson("/_snapshot/repo/snap?wait_for_completion=true",
                    DocNode.of("indices", "restore_index", "include_global_state", false)), isOk());

            assertThat(client.putJson("/_index_template/restore_ds",
                    DocNode.of("index_patterns", List.of("restore_ds*"), "data_stream", DocNode.EMPTY, "priority", 500)), isOk());
            assertThat(client.postJson("/restore_ds/_doc?refresh=true", DocNode.of("@timestamp", "2026-12-01T00:00:00Z")), isCreated());
            assertThat(client.putJson("/_snapshot/repo/snap_ds?wait_for_completion=true",
                    DocNode.of("indices", "restore_ds", "include_global_state", false)), isOk());
        }
    }

    @Before
    public void modifyIndex() throws Exception {
        try (GenericRestClient client = cluster.getAdminCertRestClient()) {
            assertThat(client.putJson("/restore_index/_doc/1?refresh=true", DocNode.of("state", "after_snapshot")), isOk());
            assertThat(client.postJson("/restore_ds/_doc?refresh=true", DocNode.of("@timestamp", "2026-12-02T00:00:00Z")), isCreated());
        }
    }

    @Test
    public void restoreOverExisting_withoutDeletePrivilege() throws Exception {
        try (GenericRestClient client = cluster.getRestClient(RESTORE_USER)) {
            assertThat(client.postJson(RESTORE, DocNode.of("indices", "restore_index", "restore_over_existing", true)), isForbidden());
        }

        assertThat(stateOfDocument("restore_index"), equalTo("after_snapshot"));
    }

    @Test
    public void restoreOverExisting_withDeletePrivilege() throws Exception {
        try (GenericRestClient client = cluster.getRestClient(RESTORE_AND_DELETE_USER)) {
            assertThat(client.postJson(RESTORE, DocNode.of("indices", "restore_index", "restore_over_existing", true)), isOk());
        }

        assertThat(stateOfDocument("restore_index"), equalTo("in_snapshot"));
    }

    @Test
    public void restoreToNewIndex_withoutDeletePrivilege() throws Exception {
        try (GenericRestClient client = cluster.getRestClient(RESTORE_USER)) {
            assertThat(client.postJson(RESTORE,
                    DocNode.of("indices", "restore_index", "rename_pattern", "restore_index", "rename_replacement", "restore_copy")), isOk());
        }

        assertThat(stateOfDocument("restore_copy"), equalTo("in_snapshot"));
        assertThat(stateOfDocument("restore_index"), equalTo("after_snapshot"));
    }

    /**
     * The pattern restore_d* matches the data stream, but not its backing indices.
     */
    @Test
    public void restoreOverExisting_dataStream_withoutDeletePrivilege() throws Exception {
        try (GenericRestClient client = cluster.getRestClient(RESTORE_USER)) {
            assertThat(client.postJson(RESTORE_DATA_STREAM, DocNode.of("indices", "restore_d*", "restore_over_existing", true)), isForbidden());
            assertThat(client.postJson(RESTORE_DATA_STREAM,
                    DocNode.of("indices", "restore_ds", "ignore_unavailable", true, "restore_over_existing", true)), isForbidden());
        }

        assertThat(documentCount("restore_ds"), greaterThan(1));
    }

    @Test
    public void restoreOverExisting_dataStream_withDeletePrivilege() throws Exception {
        try (GenericRestClient client = cluster.getRestClient(RESTORE_AND_DELETE_USER)) {
            assertThat(client.postJson(RESTORE_DATA_STREAM, DocNode.of("indices", "restore_d*", "restore_over_existing", true)), isOk());
        }

        assertThat(documentCount("restore_ds"), equalTo(1));
    }

    private static int documentCount(String index) throws Exception {
        try (GenericRestClient client = cluster.getAdminCertRestClient()) {
            GenericRestClient.HttpResponse response = client.get("/" + index + "/_count");
            assertThat(response, isOk());
            return response.getBodyAsDocNode().getNumber("count").intValue();
        }
    }

    private static String stateOfDocument(String index) throws Exception {
        try (GenericRestClient client = cluster.getAdminCertRestClient()) {
            GenericRestClient.HttpResponse response = client.get("/" + index + "/_doc/1");
            assertThat(response, isOk());
            return response.getBodyAsDocNode().getAsNode("_source").getAsString("state");
        }
    }
}
