# Job Scheduler

This is an in-process job scheduler in C++. Jobs go into a priority queue, and a background worker thread runs them in priority order. Jobs with the same priority run in submission order. Each job's status (`PENDING` → `RUNNING` → `COMPLETED` / `FAILED`) is tracked by job id.

## Files

| File | What it is |
|---|---|
| `JobScheduler_v0_original.cpp` | First attempt: busy-wait worker thread, no locking (data races; status updates go to a copy, not the map) |
| `JobScheduler.cpp` | Thread-safe scheduler: priority queue + mutex + condition variable, one worker thread |
| `JobScheduler_http.cpp` | Final version: scheduler + minimal HTTP service (`POST /api/v1/job`, `GET /api/v1/job/{id}`) |
| `java/plain/JobScheduler.java` | Plain Java port of `JobScheduler.cpp` |
| `java/spring-boot/` | Spring Boot version of the HTTP service |
| `requirements.md` | Problem statement |

## Build & run

```bash
clang++ -std=c++17 -pthread JobScheduler.cpp -o JobScheduler
./JobScheduler
```

## Expected output

```
job 1 status: 1
Executing Job 1 HIGH
job 2 status: 1
Executing Job 2 MEDIUM
job 3 status: 1
Executing Job 3 LOW
job 1 final status: 2
job 2 final status: 2
job 3 final status: 2
```

## HTTP version

```bash
clang++ -std=c++17 -pthread JobScheduler_http.cpp -o JobScheduler_http
./JobScheduler_http 8080
curl -X POST localhost:8080/api/v1/job -d '{"name":"payroll-run","type":"PAYROLL","priority":"HIGH"}'
curl localhost:8080/api/v1/job/1
```

## Java

```bash
java java/plain/JobScheduler.java                 # Java 11+
cd java/spring-boot && mvn spring-boot:run       # Java 21, port 8080
```
