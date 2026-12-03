package com.jobs.model;

public class Job {
    private final int id;
    private final String name;
    private final JobType type;
    private final Priority priority;
    private final long sequence;                      // input order
    private final Runnable task;
    private volatile Status status = Status.PENDING;  // written by workers, read by HTTP threads

    public Job(int id, String name, JobType type, Priority priority, long sequence, Runnable task) {
        this.id = id;
        this.name = name;
        this.type = type;
        this.priority = priority;
        this.sequence = sequence;
        this.task = task;
    }

    public int getId() { return id; }
    public String getName() { return name; }
    public JobType getType() { return type; }
    public Priority getPriority() { return priority; }
    public long getSequence() { return sequence; }
    public Runnable getTask() { return task; }
    public Status getStatus() { return status; }
    public void setStatus(Status status) { this.status = status; }
}
