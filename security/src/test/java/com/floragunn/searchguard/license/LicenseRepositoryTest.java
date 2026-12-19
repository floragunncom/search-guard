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

package com.floragunn.searchguard.license;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.sameInstance;

import java.util.UUID;

import org.elasticsearch.Version;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.junit.ClassRule;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import com.floragunn.codova.documents.DocNode;
import com.floragunn.searchguard.configuration.CType;
import com.floragunn.searchguard.configuration.ConfigMap;
import com.floragunn.searchguard.configuration.ConfigurationChangeListener;
import com.floragunn.searchguard.configuration.ConfigurationRepository;
import com.floragunn.searchguard.configuration.SgDynamicConfiguration;
import com.floragunn.searchsupport.util.EsLogging;

public class LicenseRepositoryTest {

    // ClusterState cannot be mocked before ES logging is initialized
    @ClassRule
    public static EsLogging esLogging = new EsLogging();

    @Test
    public void configuredLicense_isTheLicenseFromTheConfiguration() {
        ClusterService clusterService = Mockito.mock(ClusterService.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(clusterService.state().getNodes().getMaxNodeVersion()).thenReturn(Version.CURRENT);
        ConfigurationRepository configurationRepository = Mockito.mock(ConfigurationRepository.class);
        LicenseRepository licenseRepository = new LicenseRepository(Settings.EMPTY, Mockito.mock(Client.class), clusterService,
                configurationRepository);

        SearchGuardLicense license = new SearchGuardLicense(UUID.randomUUID().toString(), SearchGuardLicense.Type.FULL,
                new SearchGuardLicense.Feature[0], "2019-01-01", "2036-01-01", "Mustermann GmbH", "floragunn GmbH", "2019-01-01",
                (int) Version.CURRENT.major, "*", 32);

        // the license repository learns about a license key by a configuration change
        ArgumentCaptor<ConfigurationChangeListener> listener = ArgumentCaptor.forClass(ConfigurationChangeListener.class);
        Mockito.verify(configurationRepository).subscribeOnChange(listener.capture());
        listener.getValue().onChange(new ConfigMap.Builder("searchguard")
                .with(SgDynamicConfiguration.of(CType.LICENSE_KEY, "default", new SearchGuardLicenseKey(license, DocNode.EMPTY))).build());

        assertThat(licenseRepository.getConfiguredLicense(), sameInstance(license));
        assertThat(licenseRepository.getLicense(), sameInstance(license));
    }
}
