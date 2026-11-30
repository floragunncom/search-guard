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
package com.floragunn.searchsupport.jobs.core;

import java.time.Instant;

import org.quartz.JobDetail;
import org.quartz.Scheduler;
import org.quartz.core.JobRunShell;
import org.quartz.spi.OperableTrigger;
import org.quartz.spi.TriggerFiredBundle;

/**
 * A JobRunShell which tells the IndexJobStateStore which job is executed by which worker thread, and whether the completion of the
 * execution was reported to the job store.
 */
public class TrackingJobRunShell extends JobRunShell {

    private final IndexJobStateStore<?> jobStore;
    private volatile Thread thread;
    private volatile Instant startTime;
    private volatile boolean completionReported;

    public TrackingJobRunShell(Scheduler scheduler, TriggerFiredBundle bundle, IndexJobStateStore<?> jobStore) {
        super(scheduler, bundle);
        this.jobStore = jobStore;
    }

    @Override
    public void run() {
        thread = Thread.currentThread();
        startTime = Instant.now();
        jobStore.jobRunShellStarted(this);

        try {
            super.run();
        } finally {
            jobStore.jobRunShellFinished(this);
        }
    }

    OperableTrigger getTrigger() {
        return firedTriggerBundle.getTrigger();
    }

    JobDetail getJobDetail() {
        return firedTriggerBundle.getJobDetail();
    }

    Thread getThread() {
        return thread;
    }

    Instant getStartTime() {
        return startTime;
    }

    boolean isCompletionReported() {
        return completionReported;
    }

    void setCompletionReported() {
        completionReported = true;
    }
}
