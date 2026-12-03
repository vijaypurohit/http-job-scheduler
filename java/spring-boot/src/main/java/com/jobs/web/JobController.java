package com.jobs.web;

import com.jobs.model.Job;
import com.jobs.service.JobScheduler;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;
import java.util.NoSuchElementException;

@RestController
@RequestMapping("/api/v1/job")
public class JobController {
    private final JobScheduler scheduler;

    public JobController(JobScheduler scheduler) {  // constructor injection
        this.scheduler = scheduler;
    }

    // POST /api/v1/job  {"name":"...","type":"PAYROLL","priority":"HIGH"}  -> 201 {"jobId":1}
    @PostMapping
    public ResponseEntity<Map<String, Integer>> create(@Valid @RequestBody CreateJobRequest req) {
        Job job = scheduler.submit(req.name(), req.type(), req.priority());
        return ResponseEntity.status(HttpStatus.CREATED).body(Map.of("jobId", job.getId()));
    }

    // GET /api/v1/job/{id}
    @GetMapping("/{id}")
    public JobResponse get(@PathVariable int id) {
        return JobResponse.from(scheduler.get(id));
    }

    // GET /api/v1/job?id={id}
    @GetMapping(params = "id")
    public JobResponse getByQuery(@RequestParam int id) {
        return get(id);
    }

    @ExceptionHandler(NoSuchElementException.class)
    public ResponseEntity<Map<String, String>> notFound(NoSuchElementException e) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(Map.of("error", e.getMessage()));
    }
}
