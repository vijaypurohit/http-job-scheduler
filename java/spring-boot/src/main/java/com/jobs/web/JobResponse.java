package com.jobs.web;

import com.jobs.model.Job;
import com.jobs.model.JobType;
import com.jobs.model.Status;

public record JobResponse(int id, String name, JobType type, Status status) {
    static JobResponse from(Job job) {
        return new JobResponse(job.getId(), job.getName(), job.getType(), job.getStatus());
    }
}
