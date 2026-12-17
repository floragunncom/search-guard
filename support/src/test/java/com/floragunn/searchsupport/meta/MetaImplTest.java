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

package com.floragunn.searchsupport.meta;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

import java.util.Set;
import java.util.stream.Collectors;

import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexVersion;
import org.junit.ClassRule;
import org.junit.Test;

import com.floragunn.searchsupport.util.EsLogging;

public class MetaImplTest {

    @ClassRule
    public static EsLogging esLogging = new EsLogging();

    static final String[] MEMBERS = { "old-000001", "old-000002", "old-000003" };

    /**
     * The per-index alias metadata of the write index differs from the other members (is_write_index). The alias must still be
     * one alias with all members, also as seen from each member index.
     */
    @Test
    public void alias_withWriteIndex() {
        Meta meta = Meta.from(metadata(AliasMetadata.builder("new"), AliasMetadata.builder("new").writeIndex(true)));
        Meta.Alias alias = (Meta.Alias) meta.getIndexOrLike("new");

        assertThat(memberNames(alias), containsInAnyOrder(MEMBERS));
        assertThat(alias.writeTarget().name(), equalTo("old-000003"));

        for (String member : MEMBERS) {
            Meta.Index index = (Meta.Index) meta.getIndexOrLike(member);
            assertThat(member, index.parentAliases().only(), sameInstance(alias));
        }
    }

    @Test
    public void alias_withoutWriteIndex() {
        Meta meta = Meta.from(metadata(AliasMetadata.builder("new"), AliasMetadata.builder("new")));
        Meta.Alias alias = (Meta.Alias) meta.getIndexOrLike("new");

        assertThat(memberNames(alias), containsInAnyOrder(MEMBERS));
        assertThat(alias.writeTarget(), nullValue());
    }

    @Test
    public void alias_hidden_withWriteIndex() {
        Meta meta = Meta.from(
                metadata(AliasMetadata.builder("new").isHidden(true), AliasMetadata.builder("new").isHidden(true).writeIndex(true)));
        Meta.Alias alias = (Meta.Alias) meta.getIndexOrLike("new");

        assertThat(memberNames(alias), containsInAnyOrder(MEMBERS));
        assertThat(alias.isHidden(), equalTo(true));
    }

    /**
     * @param lastMemberAlias the alias metadata of the last member; the other members get otherMembersAlias
     */
    private static Metadata metadata(AliasMetadata.Builder otherMembersAlias, AliasMetadata.Builder lastMemberAlias) {
        Metadata.Builder metadata = Metadata.builder();

        for (int i = 0; i < MEMBERS.length; i++) {
            metadata.put(IndexMetadata.builder(MEMBERS[i])
                    .settings(Settings.builder().put(IndexMetadata.SETTING_INDEX_VERSION_CREATED.getKey(), IndexVersion.current().id()))
                    .numberOfShards(1).numberOfReplicas(0).putAlias(i == MEMBERS.length - 1 ? lastMemberAlias : otherMembersAlias));
        }

        return metadata.build();
    }

    private static Set<String> memberNames(Meta.Alias alias) {
        return alias.members().stream().map(Meta.IndexLikeObject::name).collect(Collectors.toSet());
    }
}
