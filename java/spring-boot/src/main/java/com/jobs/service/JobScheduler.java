package com.jobs.service;

import com.jobs.model.Job;
import com.jobs.model.JobType;
import com.jobs.model.Priority;
import com.jobs.model.Status;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.Comparator;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * HIGH   -> run now on the high-priority pool.
 * MEDIUM -> queue, and trigger a drain on the queue worker.
 * LOW    -> queue only; picked up by the periodic sweep (or by the next MEDIUM-triggered drain).
 * Queued jobs run one at a time, by priority then input order.
 */
@Service
public class JobScheduler {
    private static final Logger log = LoggerFactory.getLogger(JobScheduler.class);

    private static final Comparator<Job> ORDER =
            Comparator.comparing(Job::getPriority).reversed()
                      .thenComparingLong(Job::getSequence);

    private final Map<Integer, Job> jobs = new ConcurrentHashMap<>();
    private final PriorityBlockingQueue<Job> queue = new PriorityBlockingQueue<>(11, ORDER);
    private final AtomicInteger nextId = new AtomicInteger(1);
    private final AtomicLong nextSequence = new AtomicLong();

    private final ExecutorService highPool;
    // One thread runs both the periodic sweep and MEDIUM-triggered drains, so drains never overlap.
    private final ScheduledExecutorService queueWorker = Executors.newSingleThreadScheduledExecutor();

    public JobScheduler(@Value("${jobs.low-priority-sweep-seconds:5}") long sweepSeconds,
                        @Value("${jobs.high-priority-threads:4}") int highThreads) {
        this.highPool = Executors.newFixedThreadPool(highThreads);
        queueWorker.scheduleWithFixedDelay(this::drainQueue, sweepSeconds, sweepSeconds, TimeUnit.SECONDS);
    }

    public Job submit(String name, JobType type, Priority priority) {
        int id = nextId.getAndIncrement();
        Job job = new Job(id, name, type, priority, nextSequence.getAndIncrement(), mockWork(id, type));
        jobs.put(id, job);

        switch (priority) {
            case HIGH -> highPool.execute(() -> run(job));
            case MEDIUM -> {
                queue.add(job);
                queueWorker.execute(this::drainQueue);
            }
            case LOW -> queue.add(job);
        }
        return job;
    }

    public Job get(int id) {
        Job job = jobs.get(id);
        if (job == null) throw new NoSuchElementException("job " + id + " not found");
        return job;
    }

    private void drainQueue() {
        Job job;
        while ((job = queue.poll()) != null) {
            run(job);
        }
    }

    private void run(Job job) {
        job.setStatus(Status.RUNNING);
        try {
            job.getTask().run();
            job.setStatus(Status.COMPLETED);
        } catch (Exception e) {
            log.error("Job {} failed", job.getId(), e);
            job.setStatus(Status.FAILED);
        }
    }

    private static Runnable mockWork(int id, JobType type) {
        return () -> {
            try {
                Thread.sleep(2000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted");
            }
            log.info("Processed {} job {}", type, id);
        };
    }

    @PreDestroy
    public void shutdown() throws InterruptedException {
        queueWorker.execute(this::drainQueue);  // finish queued jobs, like the C++ destructor
        queueWorker.shutdown();                 // cancels the periodic sweep, runs pending drains
        highPool.shutdown();
        queueWorker.awaitTermination(1, TimeUnit.MINUTES);
        highPool.awaitTermination(1, TimeUnit.MINUTES);
    }
}
