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

import static com.floragunn.searchguard.test.RestMatchers.isForbidden;
import static com.floragunn.searchguard.test.RestMatchers.isOk;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

import org.elasticsearch.action.admin.indices.alias.Alias;
import org.elasticsearch.action.admin.indices.create.CreateIndexRequest;
import org.elasticsearch.action.admin.indices.settings.put.UpdateSettingsRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.junit.ClassRule;
import org.junit.Test;

import com.floragunn.codova.documents.DocNode;
import com.floragunn.searchguard.test.GenericRestClient;
import com.floragunn.searchguard.test.GenericRestClient.HttpResponse;
import com.floragunn.searchguard.test.TestSgConfig;
import com.floragunn.searchguard.test.TestSgConfig.Role;
import com.floragunn.searchguard.test.helper.cluster.LocalCluster;

/**
 * Rollover and resize requests can name an index to be created and aliases to be attached to it. Both happen inside
 * the rollover/resize action; no create index or alias action is executed for them. This verifies that the
 * privileges for these are required nevertheless.
 */
public class RolloverResizeAliasAuthorizationIntTest {

    static final TestSgConfig.User ROLLOVER_USER = new TestSgConfig.User("rollover_user")
            .roles(new Role("rollover_role").aliasPermissions("indices:admin/rollover", "indices:monitor/stats").on("ro_alias_*"));

    static final TestSgConfig.User ROLLOVER_CREATE_USER = new TestSgConfig.User("rollover_create_user")
            .roles(new Role("rollover_create_role").aliasPermissions("indices:admin/rollover", "indices:monitor/stats").on("ro_alias_*")
                    .indexPermissions("indices:admin/create").on("ro_new_*"));

    static final TestSgConfig.User ROLLOVER_ALIAS_USER = new TestSgConfig.User("rollover_alias_user").roles(new Role("rollover_alias_role")
            .aliasPermissions("indices:admin/rollover", "indices:monitor/stats", "indices:admin/aliases").on("ro_alias_*")
            .aliasPermissions("indices:admin/aliases").on("ro_extra_alias_*").indexPermissions("indices:admin/create", "indices:admin/aliases")
            .on("ro_new_*"));

    static final TestSgConfig.User ROLLOVER_ALIAS_USER_WITHOUT_PRIV_ON_ROLLOVER_TARGET = new TestSgConfig.User("rollover_alias_user_no_target")
            .roles(new Role("rollover_alias_no_target_role").aliasPermissions("indices:admin/rollover", "indices:monitor/stats").on("ro_alias_*")
                    .aliasPermissions("indices:admin/aliases").on("ro_extra_alias_*"));

    static final TestSgConfig.User ROLLOVER_ALIAS_USER_WITHOUT_PRIV_ON_NEW_INDEX = new TestSgConfig.User("rollover_alias_user_no_new_index")
            .roles(new Role("rollover_alias_no_new_index_role")
                    .aliasPermissions("indices:admin/rollover", "indices:monitor/stats", "indices:admin/aliases").on("ro_alias_*")
                    .aliasPermissions("indices:admin/aliases").on("ro_extra_alias_*").indexPermissions("indices:admin/create").on("ro_new_*"));

    static final TestSgConfig.User RESIZE_ALIAS_USER = new TestSgConfig.User("resize_alias_user")
            .roles(new Role("resize_alias_role").indexPermissions("indices:admin/resize").on("rs_source_*")
                    .indexPermissions("indices:admin/create", "indices:admin/aliases").on("rs_target_*").aliasPermissions("indices:admin/aliases")
                    .on("rs_alias_*"));

    static final TestSgConfig.User RESIZE_ALIAS_USER_WITHOUT_PRIV_ON_TARGET = new TestSgConfig.User("resize_alias_user_no_target")
            .roles(new Role("resize_alias_no_target_role").indexPermissions("indices:admin/resize").on("rs_source_*")
                    .indexPermissions("indices:admin/create").on("rs_target_*").aliasPermissions("indices:admin/aliases").on("rs_alias_*"));

    @ClassRule
    public static LocalCluster.Embedded cluster = new LocalCluster.Builder().singleNode().sslEnabled()
            .users(ROLLOVER_USER, ROLLOVER_CREATE_USER, ROLLOVER_ALIAS_USER, ROLLOVER_ALIAS_USER_WITHOUT_PRIV_ON_ROLLOVER_TARGET,
                    ROLLOVER_ALIAS_USER_WITHOUT_PRIV_ON_NEW_INDEX, RESIZE_ALIAS_USER, RESIZE_ALIAS_USER_WITHOUT_PRIV_ON_TARGET)
            .embedded().build();

    @Test
    public void rollover_generatedIndexName() throws Exception {
        createRolloverAlias("ro_alias_a", "ro_idx_a-000001");

        try (GenericRestClient client = cluster.getRestClient(ROLLOVER_USER)) {
            HttpResponse response = client.post("/ro_alias_a/_rollover");
            assertThat(response, isOk());
            assertThat(indexExists("ro_idx_a-000002"), is(true));
        }
    }

    @Test
    public void rollover_explicitNewIndex_withoutCreatePrivilege() throws Exception {
        createRolloverAlias("ro_alias_b", "ro_idx_b-000001");

        try (GenericRestClient client = cluster.getRestClient(ROLLOVER_USER)) {
            HttpResponse response = client.post("/ro_alias_b/_rollover/ro_new_b");
            assertThat(response, isForbidden());
            assertThat(indexExists("ro_new_b"), is(false));
        }
    }

    @Test
    public void rollover_explicitNewIndex_withCreatePrivilege() throws Exception {
        createRolloverAlias("ro_alias_c", "ro_idx_c-000001");

        try (GenericRestClient client = cluster.getRestClient(ROLLOVER_CREATE_USER)) {
            HttpResponse response = client.post("/ro_alias_c/_rollover/ro_new_c");
            assertThat(response, isOk());
            assertThat(indexExists("ro_new_c"), is(true));
        }
    }

    @Test
    public void rollover_aliasesInBody_withoutAliasPrivilegeOnRolloverTarget() throws Exception {
        createRolloverAlias("ro_alias_d", "ro_idx_d-000001");

        try (GenericRestClient client = cluster.getRestClient(ROLLOVER_ALIAS_USER_WITHOUT_PRIV_ON_ROLLOVER_TARGET)) {
            HttpResponse response = client.postJson("/ro_alias_d/_rollover", DocNode.of("aliases.ro_extra_alias_d", DocNode.EMPTY));
            assertThat(response, isForbidden());
            assertThat(aliasExists("ro_extra_alias_d"), is(false));
            assertThat(indexExists("ro_idx_d-000002"), is(false));
        }
    }

    @Test
    public void rollover_aliasesInBody_withoutPrivilegeForThatAlias() throws Exception {
        createRolloverAlias("ro_alias_e", "ro_idx_e-000001");

        try (GenericRestClient client = cluster.getRestClient(ROLLOVER_ALIAS_USER)) {
            HttpResponse response = client.postJson("/ro_alias_e/_rollover", DocNode.of("aliases.other_alias_e", DocNode.EMPTY));
            assertThat(response, isForbidden());
            assertThat(aliasExists("other_alias_e"), is(false));
            assertThat(indexExists("ro_idx_e-000002"), is(false));
        }
    }

    @Test
    public void rollover_aliasesInBody_withAliasPrivilege() throws Exception {
        createRolloverAlias("ro_alias_f", "ro_idx_f-000001");

        try (GenericRestClient client = cluster.getRestClient(ROLLOVER_ALIAS_USER)) {
            HttpResponse response = client.postJson("/ro_alias_f/_rollover", DocNode.of("aliases.ro_extra_alias_f", DocNode.EMPTY));
            assertThat(response, isOk());
            assertThat(aliasExists("ro_extra_alias_f"), is(true));
        }
    }

    @Test
    public void rollover_explicitNewIndexAndAliasesInBody_withoutAliasPrivilegeOnNewIndex() throws Exception {
        createRolloverAlias("ro_alias_g", "ro_idx_g-000001");

        try (GenericRestClient client = cluster.getRestClient(ROLLOVER_ALIAS_USER_WITHOUT_PRIV_ON_NEW_INDEX)) {
            HttpResponse response = client.postJson("/ro_alias_g/_rollover/ro_new_g", DocNode.of("aliases.ro_extra_alias_g", DocNode.EMPTY));
            assertThat(response, isForbidden());
            assertThat(aliasExists("ro_extra_alias_g"), is(false));
            assertThat(indexExists("ro_new_g"), is(false));
        }
    }

    @Test
    public void rollover_explicitNewIndexAndAliasesInBody_withAllPrivileges() throws Exception {
        createRolloverAlias("ro_alias_h", "ro_idx_h-000001");

        try (GenericRestClient client = cluster.getRestClient(ROLLOVER_ALIAS_USER)) {
            HttpResponse response = client.postJson("/ro_alias_h/_rollover/ro_new_h", DocNode.of("aliases.ro_extra_alias_h", DocNode.EMPTY));
            assertThat(response, isOk());
            assertThat(aliasExists("ro_extra_alias_h"), is(true));
            assertThat(indexExists("ro_new_h"), is(true));
        }
    }

    @Test
    public void resize_aliasesInBody_withoutAliasPrivilegeOnTarget() throws Exception {
        createResizeSource("rs_source_i");

        try (GenericRestClient client = cluster.getRestClient(RESIZE_ALIAS_USER_WITHOUT_PRIV_ON_TARGET)) {
            HttpResponse response = client.postJson("/rs_source_i/_clone/rs_target_i", DocNode.of("aliases.rs_alias_i", DocNode.EMPTY));
            assertThat(response, isForbidden());
            assertThat(aliasExists("rs_alias_i"), is(false));
            assertThat(indexExists("rs_target_i"), is(false));
        }
    }

    @Test
    public void resize_aliasesInBody_withoutPrivilegeForThatAlias() throws Exception {
        createResizeSource("rs_source_j");

        try (GenericRestClient client = cluster.getRestClient(RESIZE_ALIAS_USER)) {
            HttpResponse response = client.postJson("/rs_source_j/_clone/rs_target_j", DocNode.of("aliases.other_alias_j", DocNode.EMPTY));
            assertThat(response, isForbidden());
            assertThat(aliasExists("other_alias_j"), is(false));
            assertThat(indexExists("rs_target_j"), is(false));
        }
    }

    @Test
    public void resize_aliasesInBody_withAliasPrivilege() throws Exception {
        createResizeSource("rs_source_k");

        try (GenericRestClient client = cluster.getRestClient(RESIZE_ALIAS_USER)) {
            HttpResponse response = client.postJson("/rs_source_k/_clone/rs_target_k", DocNode.of("aliases.rs_alias_k", DocNode.EMPTY));
            assertThat(response, isOk());
            assertThat(aliasExists("rs_alias_k"), is(true));
        }
    }

    private static void createRolloverAlias(String alias, String index) {
        Client client = cluster.getInternalNodeClient();
        client.admin().indices().create(new CreateIndexRequest(index).alias(new Alias(alias).writeIndex(true))).actionGet();
    }

    private static void createResizeSource(String index) {
        Client client = cluster.getInternalNodeClient();
        client.admin().indices().create(new CreateIndexRequest(index).settings(Settings.builder().put("index.number_of_shards", 1).build()))
                .actionGet();
        client.admin().indices().updateSettings(new UpdateSettingsRequest(index).settings(Settings.builder().put("index.blocks.write", true).build()))
                .actionGet();
    }

    private static ProjectMetadata projectMetadata() {
        return cluster.getInjectable(ClusterService.class).state().metadata().getProject();
    }

    private static boolean indexExists(String index) {
        return projectMetadata().hasIndex(index);
    }

    private static boolean aliasExists(String alias) {
        return projectMetadata().hasAlias(alias);
    }
}
