/*
 * Copyright 2020-2021 floragunn GmbH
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

import java.util.HashMap;
import java.util.Map;

import org.quartz.Job;

import com.floragunn.codova.documents.DocNode;
import com.floragunn.codova.validation.ConfigValidationException;
import com.floragunn.searchsupport.jobs.config.DefaultJobConfig;
import com.floragunn.searchsupport.jobs.config.DefaultJobConfigFactory;

public class ConstantHashJobConfig extends DefaultJobConfig {

    private int hashCode;

    public ConstantHashJobConfig(Class<? extends Job> jobClass) {
        super(jobClass);
    }

    public int hashCode() {
        return hashCode;
    }

    public static class Factory extends DefaultJobConfigFactory {

        public Factory(Class<? extends Job> jobClass) {
            super(jobClass);
        }

        @Override
        protected DefaultJobConfig createObject(String id, DocNode jsonNode) {
            return new ConstantHashJobConfig(getJobClass(jsonNode));
        }

        /**
         * Passes the attributes evaluated by JobExecutionEngineTest.TestJob on to the job data.
         */
        @Override
        protected Map<String, Object> getJobDataMap(DocNode jsonNode) {
            Map<String, Object> result = new HashMap<>();

            if (jsonNode.hasNonNull("name")) {
                result.put("name", jsonNode.getAsString("name"));
            }

            if (jsonNode.hasNonNull("delay")) {
                result.put("delay", jsonNode.get("delay"));
            }

            return result;
        }

        @Override
        protected DefaultJobConfig createFromJsonNode(String id, DocNode jsonNode, long version) throws ConfigValidationException {
            ConstantHashJobConfig result = (ConstantHashJobConfig) super.createFromJsonNode(id, jsonNode, version);

            if (jsonNode.hasNonNull("hash")) {
                result.hashCode = Integer.parseInt(jsonNode.getAsString("hash"));
            } else {
                result.hashCode = result.getJobKey().hashCode();
            }

            return result;
        }
    }
}
