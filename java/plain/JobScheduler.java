// Plain Java port of JobScheduler.cpp : one worker thread runs jobs by priority, then input order.
//
// Run (Java 11+, single-file source):  java JobScheduler.java
//
// C++ -> Java
//   priority_queue + mutex + condition_variable  ->  PriorityBlockingQueue (take() blocks until a job exists)
//   unordered_map + mutex                         ->  ConcurrentHashMap (putIfAbsent = atomic duplicate check)
//   destructor (stop flag + notify + join)        ->  shutdown(): enqueue a "poison pill", then join()

import java.util.Comparator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.atomic.AtomicLong;

public class JobScheduler {

    enum Priority { LOW, MEDIUM, HIGH }

    enum Status { PENDING, RUNNING, COMPLETED, FAILED }

    static class Job {
        final int id;
        final String name;
        final Priority priority;
        final Runnable callback;
        long sequence;                            // input order, set by the scheduler
        volatile Status status = Status.PENDING;  // written by worker, read by callers

        Job(int id, Priority priority, String name, Runnable callback) {
            this.id = id;
            this.priority = priority;
            this.name = name;
            this.callback = callback;
        }
    }

    // Higher priority first; same priority -> earlier sequence first.
    private static final Comparator<Job> ORDER =
            Comparator.comparing((Job j) -> j.priority).reversed()
                      .thenComparingLong(j -> j.sequence);

    // Sentinel: lowest priority + max sequence, so it is taken only after every real job (drain on shutdown).
    private static final Job POISON = new Job(-1, Priority.LOW, "poison", null);
    static { POISON.sequence = Long.MAX_VALUE; }

    private final PriorityBlockingQueue<Job> jobQueue = new PriorityBlockingQueue<>(11, ORDER);
    private final Map<Integer, Job> jobMap = new ConcurrentHashMap<>();
    private final AtomicLong nextSequence = new AtomicLong();
    private volatile boolean running = true;
    private final Thread worker = new Thread(this::executeJobs, "job-worker");

    public JobScheduler() {
        worker.start();
    }

    public int addJob(Job job) {
        if (!running) throw new IllegalStateException("Scheduler is shut down");
        job.status = Status.PENDING;
        job.sequence = nextSequence.getAndIncrement();
        if (jobMap.putIfAbsent(job.id, job) != null) {
            throw new IllegalArgumentException("Job ID already exists");
        }
        jobQueue.put(job);  // unbounded: never blocks; wakes the worker
        return job.id;
    }

    public Status getStatus(int id) {
        Job job = jobMap.get(id);
        if (job == null) throw new IllegalArgumentException("Job ID not found");
        return job.status;
    }

    public void shutdown() throws InterruptedException {
        running = false;
        jobQueue.put(POISON);
        worker.join();
    }

    private void executeJobs() {
        while (true) {
            Job job;
            try {
                job = jobQueue.take();  // sleeps until a job arrives
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (job == POISON) return;

            // Map and queue hold the same object, so updating it updates the map entry.
            job.status = Status.RUNNING;
            System.out.println("job " + job.id + " status: " + Status.RUNNING);
            try {
                if (job.callback != null) job.callback.run();
                job.status = Status.COMPLETED;
            } catch (Exception e) {
                System.err.println("Job " + job.id + " failed: " + e.getMessage());
                job.status = Status.FAILED;
            }
        }
    }

    public static void main(String[] args) throws InterruptedException {
        Job job3 = new Job(3, Priority.LOW, "Job 3", () -> System.out.println("Executing Job 3 LOW"));
        Job job2 = new Job(2, Priority.MEDIUM, "Job 2", () -> System.out.println("Executing Job 2 MEDIUM"));
        Job job1 = new Job(1, Priority.HIGH, "Job 1", () -> System.out.println("Executing Job 1 HIGH"));

        JobScheduler scheduler = new JobScheduler();
        scheduler.addJob(job3);
        scheduler.addJob(job2);
        scheduler.addJob(job1);

        Thread.sleep(1000);
        for (int id : new int[]{1, 2, 3}) {
            System.out.println("job " + id + " final status: " + scheduler.getStatus(id));
        }
        scheduler.shutdown();
    }
}
