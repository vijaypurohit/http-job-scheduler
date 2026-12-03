package com.jobs.web;

import com.jobs.model.JobType;
import com.jobs.model.Priority;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

// Jackson maps the JSON body onto this record; unknown enum values -> 400 automatically.
public record CreateJobRequest(
        @NotBlank String name,
        @NotNull JobType type,
        @NotNull Priority priority) {}
