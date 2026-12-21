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

import static com.floragunn.searchguard.test.RestMatchers.isBadRequest;
import static com.floragunn.searchguard.test.RestMatchers.isCreated;
import static com.floragunn.searchguard.test.RestMatchers.isForbidden;
import static com.floragunn.searchguard.test.RestMatchers.isNotFound;
import static com.floragunn.searchguard.test.RestMatchers.isOk;
import static com.floragunn.searchguard.test.RestMatchers.json;
import static com.floragunn.searchguard.test.RestMatchers.nodeAt;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;

import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

import com.floragunn.codova.documents.DocNode;
import com.floragunn.searchguard.test.GenericRestClient;
import com.floragunn.searchguard.test.TestSgConfig;
import com.floragunn.searchguard.test.TestSgConfig.Role;
import com.floragunn.searchguard.test.helper.cluster.LocalCluster;

/**
 * Authorization of ES|QL data sources and datasets (ES|QL data federation).
 *
 * Data sources are administered with cluster privileges (cluster:admin/esql/data_source/*). Datasets are authorized
 * by their name, like indices (indices:admin/esql/dataset/*, indices:data/read/esql/resolve_datasets). A dataset makes
 * the data source it refers to - and the credentials stored there - available for reading the resource the dataset
 * names. Thus, creating a dataset additionally requires the cluster privilege
 * cluster:admin/esql/dataset/authorize_datasource.
 */
public class EsqlDatasetAuthorizationIntTest {

    static final TestSgConfig.User DATASET_ADMIN = new TestSgConfig.User("dataset_admin").roles(new Role("dataset_admin_role")
            .clusterPermissions("cluster:admin/esql/dataset/authorize_datasource").indexPermissions("SGS_MANAGE", "SGS_READ").on("ds_a_*"));

    static final TestSgConfig.User INDEX_ADMIN = new TestSgConfig.User("index_admin")
            .roles(new Role("index_admin_role").clusterPermissions("SGS_CLUSTER_COMPOSITE_OPS").indexPermissions("*").on("ds_a_*"));

    static final TestSgConfig.User ALL_DATASETS_ADMIN = new TestSgConfig.User("all_datasets_admin").roles(new Role("all_datasets_admin_role")
            .clusterPermissions("cluster:admin/esql/dataset/authorize_datasource").indexPermissions("SGS_MANAGE", "SGS_READ").on("*"));

    // An ES|QL query request as such requires the privilege indices:data/read/esql for all indices. The datasets and indices
    // a query reads are authorized by the requests ES|QL sends for these on behalf of the user.
    static final TestSgConfig.User READER = new TestSgConfig.User("reader").roles(new Role("reader_role")
            .clusterPermissions("SGS_CLUSTER_COMPOSITE_OPS").indexPermissions("SGS_READ").on("ds_a_*").indexPermissions("indices:data/read/esql").on("*"));

    static final TestSgConfig.User OTHER_READER = new TestSgConfig.User("other_reader")
            .roles(new Role("other_reader_role").clusterPermissions("SGS_CLUSTER_COMPOSITE_OPS").indexPermissions("SGS_READ").on("ds_b_*"));

    @ClassRule
    public static LocalCluster cluster = new LocalCluster.Builder().singleNode().sslEnabled()
            .users(DATASET_ADMIN, ALL_DATASETS_ADMIN, INDEX_ADMIN, READER, OTHER_READER).enterpriseModulesEnabled().useExternalProcessCluster()
            .build();

    @BeforeClass
    public static void createDataSource() throws Exception {
        try (GenericRestClient client = cluster.getAdminCertRestClient()) {
            // ES|QL data federation requires an enterprise license
            assertThat(client.post("/_license/start_trial?acknowledge=true"), isOk());
            assertThat(client.putJson("/_query/data_source/source", DocNode.of("type", "s3")), isOk());
            assertThat(client.putJson("/_query/dataset/ds_a_existing", dataset("existing")), isOk());
            assertThat(client.putJson("/_query/dataset/ds_b_existing", dataset("existing")), isOk());
            assertThat(client.putJson("/ds_b_index/_doc/1?refresh=true", DocNode.of("category", "index")), isCreated());
            // With a view in the cluster, ES|QL additionally resolves views; with wildcards_match_datasets, that request refers to datasets as well
            assertThat(client.putJson("/_query/view/view_of_ds_b_index", DocNode.of("query", "FROM ds_b_index")), isOk());
        }
    }

    @Test
    public void putDataset() throws Exception {
        try (GenericRestClient client = cluster.getRestClient(DATASET_ADMIN)) {
            assertThat(client.putJson("/_query/dataset/ds_a_dataset_admin", dataset("dataset_admin")), isOk());
            assertThat(client.putJson("/_query/dataset/ds_b_dataset_admin", dataset("dataset_admin")), isForbidden());
        }
    }

    @Test
    public void putDataset_withoutDataSourcePrivilege() throws Exception {
        try (GenericRestClient client = cluster.getRestClient(INDEX_ADMIN)) {
            assertThat(client.putJson("/_query/dataset/ds_a_index_admin", dataset("index_admin")), isForbidden());
            // Replacing an existing dataset changes the resource which is read with the credentials of the data source
            assertThat(client.putJson("/_query/dataset/ds_a_existing", dataset("index_admin")), isForbidden());
        }

        try (GenericRestClient client = cluster.getAdminCertRestClient()) {
            GenericRestClient.HttpResponse response = client.get("/_query/dataset/ds_a_existing");
            assertThat(response, isOk());
            assertThat(response, json(nodeAt("datasets[*].resource", contains("s3://bucket/existing.csv"))));
            assertThat(client.get("/_query/dataset/ds_a_index_admin"), isNotFound());
        }
    }

    @Test
    public void dataSource_requiresClusterPrivilege() throws Exception {
        try (GenericRestClient client = cluster.getRestClient(INDEX_ADMIN)) {
            assertThat(client.get("/_query/data_source/source"), isForbidden());
            assertThat(client.putJson("/_query/data_source/source_of_index_admin", DocNode.of("type", "s3")), isForbidden());
            assertThat(client.delete("/_query/data_source/source"), isForbidden());
        }

        // The privilege for referring to data sources in datasets does not allow to administer data sources
        try (GenericRestClient client = cluster.getRestClient(DATASET_ADMIN)) {
            assertThat(client.get("/_query/data_source/source"), isForbidden());
            assertThat(client.putJson("/_query/data_source/source_of_dataset_admin", DocNode.of("type", "s3")), isForbidden());
        }
    }

    @Test
    public void getDataset() throws Exception {
        try (GenericRestClient client = cluster.getRestClient(DATASET_ADMIN)) {
            GenericRestClient.HttpResponse response = client.get("/_query/dataset/ds_a_existing");
            assertThat(response, isOk());
            assertThat(response, json(nodeAt("datasets[*].name", contains("ds_a_existing"))));
            assertThat(client.get("/_query/dataset/ds_b_existing"), isForbidden());
        }

        try (GenericRestClient client = cluster.getRestClient(READER)) {
            assertThat(client.get("/_query/dataset/ds_a_existing"), isForbidden());
        }
    }

    /**
     * Elasticsearch expands wildcards to datasets. Search Guard must check the privileges for each dataset matched by a wildcard.
     */
    @Test
    public void getDataset_wildcard() throws Exception {
        try (GenericRestClient client = cluster.getRestClient(OTHER_READER)) {
            assertThat(client.get("/_query/dataset"), isForbidden());
            assertThat(client.get("/_query/dataset/ds_a_*"), isForbidden());
        }

        try (GenericRestClient client = cluster.getRestClient(DATASET_ADMIN)) {
            assertThat(client.get("/_query/dataset"), isForbidden());
            // ds_b_e* matches a dataset, but no index: only the datasets matched by the wildcard can be the reason for the denial
            assertThat(client.get("/_query/dataset/ds_b_e*"), isForbidden());
            assertThat(client.get("/_query/dataset/ds_*_existing"), isForbidden());

            GenericRestClient.HttpResponse response = client.get("/_query/dataset/ds_a_e*");
            assertThat(response, isOk());
            assertThat(response, json(nodeAt("datasets[*].name", contains("ds_a_existing"))));

            // ES resolves date math in the names of datasets: <{now{'ds_b_existing'|+00:00}}> is ds_b_existing
            assertThat(client.get("/_query/dataset/%3C%7Bnow%7B'ds_b_existing'%7C%2B00%3A00%7D%7D%3E"), isForbidden());
        }

        try (GenericRestClient client = cluster.getRestClient(ALL_DATASETS_ADMIN)) {
            GenericRestClient.HttpResponse response = client.get("/_query/dataset/ds_*_existing");
            assertThat(response, isOk());
            assertThat(response, json(nodeAt("datasets[*].name", containsInAnyOrder("ds_a_existing", "ds_b_existing"))));
        }
    }

    @Test
    public void deleteDataset_wildcard() throws Exception {
        try (GenericRestClient client = cluster.getRestClient(DATASET_ADMIN)) {
            assertThat(client.delete("/_query/dataset/ds_b_e*"), isForbidden());
            assertThat(client.delete("/_query/dataset/ds_b_existing"), isForbidden());
        }

        try (GenericRestClient client = cluster.getAdminCertRestClient()) {
            assertThat(client.get("/_query/dataset/ds_b_existing"), isOk());
        }
    }

    @Test
    public void queryDataset() throws Exception {
        try (GenericRestClient client = cluster.getRestClient(OTHER_READER)) {
            assertThat(client.postJson("/_query", DocNode.of("query", "FROM ds_a_existing | LIMIT 5")), isForbidden());
        }

        // The data source of this test has no credentials and no endpoint; thus, an authorized query fails when it accesses the data source
        try (GenericRestClient client = cluster.getRestClient(READER)) {
            GenericRestClient.HttpResponse response = client.postJson("/_query", DocNode.of("query", "FROM ds_a_existing | LIMIT 5"));
            assertThat(response, isBadRequest());
            assertThat(response, json(nodeAt("error.reason", containsString("S3 data source requires a configuration"))));
        }
    }

    @Test
    public void queryDataset_wildcard() throws Exception {
        String query = "SET wildcards_match_datasets=true; FROM ds_a_* | LIMIT 5";

        try (GenericRestClient client = cluster.getRestClient(OTHER_READER)) {
            assertThat(client.postJson("/_query", DocNode.of("query", query)), isForbidden());
        }

        try (GenericRestClient client = cluster.getRestClient(READER)) {
            GenericRestClient.HttpResponse response = client.postJson("/_query", DocNode.of("query", query));
            assertThat(response, isBadRequest());
            assertThat(response, json(nodeAt("error.reason", containsString("S3 data source requires a configuration"))));
        }
    }

    /**
     * Search Guard cannot reduce a request to the datasets a user is authorized for. Thus, the request must be denied.
     */
    @Test
    public void queryDataset_partiallyAuthorized() throws Exception {
        try (GenericRestClient client = cluster.getRestClient(READER)) {
            assertThat(client.postJson("/_query", DocNode.of("query", "FROM ds_a_existing, ds_b_existing | LIMIT 5")), isForbidden());

            assertThat(client.postJson("/_query", DocNode.of("query", "SET wildcards_match_datasets=true; FROM ds_*_existing | LIMIT 5")),
                    isForbidden());
        }
    }

    /**
     * Without wildcards_match_datasets, wildcards refer only to indices: ds_b_existing is a dataset, but not part of the query.
     */
    @Test
    public void queryIndex_wildcard() throws Exception {
        try (GenericRestClient client = cluster.getRestClient(OTHER_READER)) {
            GenericRestClient.HttpResponse response = client.postJson("/_query", DocNode.of("query", "FROM ds_b_* | KEEP category | LIMIT 5"));
            assertThat(response, isOk());
            assertThat(response, json(nodeAt("values[*][0]", contains("index"))));
        }
    }

    private static DocNode dataset(String file) {
        return DocNode.of("data_source", "source", "resource", "s3://bucket/" + file + ".csv");
    }
}
