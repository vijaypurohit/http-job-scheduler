
// Final (v3): v2 + HTTP service, as per requirements.
//  - Job gets a `jobType` (PAYROLL / HR / LEAVE); callback is a mock worker
//  - JobScheduler::getJob() to read a job for the GET endpoint
//  - Minimal HTTP server (POSIX sockets, no external libraries):
//      POST /api/v1/job       {"name":"...","type":"PAYROLL","priority":"HIGH"} -> {"jobId":1}
//      GET  /api/v1/job/{id}  (or /api/v1/job?id={id})  -> {"id":1,"name":"...","status":"..."}
//
// Build: clang++ -std=c++17 -pthread JobScheduler_http.cpp -o JobScheduler_http
// Run:   ./JobScheduler_http [port]     (default 8080)

#include <iostream>
#include <string>
#include <functional>
#include <queue>
#include <thread>
#include <unordered_map>
#include <stdexcept>
#include <chrono>
#include <mutex>
#include <condition_variable>
#include <vector>
#include <atomic>
#include <sstream>
#include <algorithm>
#include <csignal>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
using namespace std;

enum class PRIORITY {
    LOW,
    MEDIUM,
    HIGH
};

enum class STATUS {
    PENDING,
    RUNNING,
    COMPLETED,
    FAILED
};

string statusToString(STATUS s) {
    switch (s) {
        case STATUS::PENDING:   return "PENDING";
        case STATUS::RUNNING:   return "RUNNING";
        case STATUS::COMPLETED: return "COMPLETED";
        case STATUS::FAILED:    return "FAILED";
    }
    return "UNKNOWN";
}

class Job {
    public:
    int id = 0;
    string jobName;
    string jobType;    // PAYROLL, HR, LEAVE
    PRIORITY priority = PRIORITY::LOW;
    STATUS status = STATUS::PENDING;
    function<void()> callback;
    long sequence = 0; // input order, set by the scheduler

    bool operator < (const Job& other) const {
        if (priority != other.priority) {
            return static_cast<int>(priority) < static_cast<int>(other.priority);
        }
        return sequence > other.sequence; // same priority -> earlier job first
    }
    // Rule of Zero: compiler-generated copy/move are correct (and keep move enabled).
    Job() = default;
    Job(int id, PRIORITY prio, string name, function<void()> func)
        : id(id), jobName(std::move(name)), priority(prio), callback(std::move(func)) {}
};


class JobScheduler {
    private:
        priority_queue<Job> jobQueue;   // MEDIUM and LOW jobs waiting to be processed
        unordered_map<int, Job> jobMap; // to keep track of jobs by their ID
        bool is_running = false;
        thread worker_thread;
        mutex mtx;              // protects jobQueue, jobMap, is_running, mediumJobsQueued
        condition_variable cv;
        long nextSequence = 0;
        int mediumJobsQueued = 0;
        vector<thread> highPriorityWorkers;
        chrono::seconds lowPrioritySweepInterval;
    public:

    JobScheduler(chrono::seconds sweepInterval = chrono::seconds(5))
        : lowPrioritySweepInterval(sweepInterval) {
       is_running = true;
       worker_thread = thread(&JobScheduler::executeJob, this);
    }

    ~JobScheduler() {
        {
            lock_guard<mutex> lock(mtx);
            is_running = false;
        }
        cv.notify_all();
        if (worker_thread.joinable()) {
            worker_thread.join();
        }
        for (auto& t : highPriorityWorkers) {
            if (t.joinable()) t.join();
        }
    }

    int addJob(Job job){ // by value: caller's Job is not modified
        int id = job.id;
        bool notifyWorker = false;
        {
            lock_guard<mutex> lock(mtx);
            if(jobMap.find(id) != jobMap.end()){
                throw invalid_argument("Job ID already exists");
            }
            job.status = STATUS::PENDING;
            job.sequence = nextSequence++;
            jobMap.emplace(id, job);

            switch (job.priority) {
                case PRIORITY::HIGH:    // process immediately
                    highPriorityWorkers.emplace_back(&JobScheduler::runJob, this, std::move(job));
                    break;
                case PRIORITY::MEDIUM:  // record for later processing, wake the worker
                    jobQueue.push(std::move(job));
                    mediumJobsQueued++;
                    notifyWorker = true;
                    break;
                case PRIORITY::LOW:     // record only, don't trigger processing
                    jobQueue.push(std::move(job));
                    break;
            }
        }
        if (notifyWorker) cv.notify_one();
        return id;
    }

    STATUS getStatus(int id){
        lock_guard<mutex> lock(mtx);
        auto it = jobMap.find(id);
        if(it == jobMap.end()){
            throw invalid_argument("Job ID not found");
        }
        return it->second.status;
    }

    Job getJob(int id){
        lock_guard<mutex> lock(mtx);
        auto it = jobMap.find(id);
        if(it == jobMap.end()){
            throw invalid_argument("Job ID not found");
        }
        return it->second;
    }

    private:
        void setStatus(int id, STATUS status) {
            lock_guard<mutex> lock(mtx);
            jobMap.at(id).status = status;
        }

        // Mock worker: runs one job and records its outcome.
        void runJob(Job job) {
            setStatus(job.id, STATUS::RUNNING);
            STATUS result = STATUS::FAILED;
            try {
                if (job.callback) job.callback();
                result = STATUS::COMPLETED;
            } catch (const exception& e) {
                cerr << "Job " << job.id << " failed: " << e.what() << endl;
            } catch (...) {
                cerr << "Job " << job.id << " failed with unknown exception." << endl;
            }
            setStatus(job.id, result);
        }

        // Background worker: wakes when a MEDIUM job arrives, or periodically
        // to sweep LOW jobs. Processes queued jobs by priority, then input order.
        void executeJob() {
            unique_lock<mutex> lock(mtx);
            while(true){
                cv.wait_for(lock, lowPrioritySweepInterval,
                            [this]{ return !is_running || mediumJobsQueued > 0; });

                while(!jobQueue.empty()){
                    Job job = jobQueue.top(); jobQueue.pop();
                    if (job.priority == PRIORITY::MEDIUM) mediumJobsQueued--;

                    lock.unlock();      // don't hold the lock while the job runs
                    runJob(std::move(job));
                    lock.lock();
                }
                if(!is_running) break;
            }
        }
};


// ---------------------------------------------------------------------------
// HTTP layer
// ---------------------------------------------------------------------------

// Extracts a string field from a flat JSON body, e.g. {"name": "abc"}.
bool jsonGetString(const string& body, const string& key, string& out) {
    size_t pos = body.find("\"" + key + "\"");
    if (pos == string::npos) return false;
    pos = body.find(':', pos);
    if (pos == string::npos) return false;
    pos = body.find('"', pos);
    if (pos == string::npos) return false;
    size_t end = body.find('"', pos + 1);
    if (end == string::npos) return false;
    out = body.substr(pos + 1, end - pos - 1);
    return true;
}

string jsonEscape(const string& s) {
    string out;
    for (char c : s) {
        if (c == '"' || c == '\\') out += '\\';
        if (static_cast<unsigned char>(c) >= 0x20) out += c;
    }
    return out;
}

string toUpper(string s) {
    transform(s.begin(), s.end(), s.begin(), ::toupper);
    return s;
}

class HttpServer {
    private:
        JobScheduler& scheduler;
        atomic<int> nextJobId{1};

        struct Response { int code; string body; };

        Response error(int code, const string& msg) {
            return {code, "{\"error\":\"" + jsonEscape(msg) + "\"}"};
        }

        // POST /api/v1/job
        Response createJob(const string& body) {
            string name, type, priority;
            if (!jsonGetString(body, "name", name) || name.empty())
                return error(400, "'name' is required");
            if (!jsonGetString(body, "type", type))
                return error(400, "'type' is required");
            if (!jsonGetString(body, "priority", priority))
                return error(400, "'priority' is required");

            type = toUpper(type);
            if (type != "PAYROLL" && type != "HR" && type != "LEAVE")
                return error(400, "type must be PAYROLL, HR or LEAVE");

            PRIORITY prio;
            priority = toUpper(priority);
            if (priority == "HIGH")        prio = PRIORITY::HIGH;
            else if (priority == "MEDIUM") prio = PRIORITY::MEDIUM;
            else if (priority == "LOW")    prio = PRIORITY::LOW;
            else return error(400, "priority must be HIGH, MEDIUM or LOW");

            int id = nextJobId++;
            Job job(id, prio, name, [id, type](){
                this_thread::sleep_for(chrono::seconds(2)); // mock work
                cout << "Processed " << type << " job " << id << endl;
            });
            job.jobType = type;
            scheduler.addJob(job);
            return {201, "{\"jobId\":" + to_string(id) + "}"};
        }

        // GET /api/v1/job/{id}
        Response getJob(const string& idStr) {
            if (idStr.empty() || idStr.size() > 9 || !all_of(idStr.begin(), idStr.end(), ::isdigit))
                return error(400, "invalid job id");
            try {
                Job job = scheduler.getJob(stoi(idStr));
                return {200, "{\"id\":" + to_string(job.id) +
                             ",\"name\":\"" + jsonEscape(job.jobName) + "\"" +
                             ",\"status\":\"" + statusToString(job.status) + "\"}"};
            } catch (const invalid_argument&) {
                return error(404, "job not found");
            }
        }

        Response route(const string& method, const string& target, const string& body) {
            const string base = "/api/v1/job";
            string path = target.substr(0, target.find('?'));
            string query = target.find('?') == string::npos ? "" : target.substr(target.find('?') + 1);

            if (path == base && method == "POST") return createJob(body);
            if (path == base && method == "GET" && query.rfind("id=", 0) == 0) return getJob(query.substr(3));
            if (path.rfind(base + "/", 0) == 0 && method == "GET") return getJob(path.substr(base.size() + 1));
            if (path == base || path.rfind(base + "/", 0) == 0) return error(405, "method not allowed");
            return error(404, "not found");
        }

        void handleClient(int client) {
            // read headers
            string data;
            char buf[4096];
            size_t headerEnd;
            while ((headerEnd = data.find("\r\n\r\n")) == string::npos) {
                ssize_t n = recv(client, buf, sizeof(buf), 0);
                if (n <= 0 || data.size() > 64 * 1024) { close(client); return; }
                data.append(buf, n);
            }
            istringstream head(data.substr(0, headerEnd));
            string method, target, line;
            head >> method >> target;

            size_t contentLength = 0;
            while (getline(head, line)) {
                if (toUpper(line).rfind("CONTENT-LENGTH:", 0) == 0)
                    contentLength = strtoul(line.c_str() + 15, nullptr, 10);
            }
            // read body
            string body = data.substr(headerEnd + 4);
            while (body.size() < contentLength && contentLength <= 1024 * 1024) {
                ssize_t n = recv(client, buf, sizeof(buf), 0);
                if (n <= 0) break;
                body.append(buf, n);
            }

            Response res = route(method, target, body);
            string reason = res.code == 200 ? "OK" : res.code == 201 ? "Created" :
                            res.code == 400 ? "Bad Request" : res.code == 404 ? "Not Found" :
                            "Method Not Allowed";
            string out = "HTTP/1.1 " + to_string(res.code) + " " + reason + "\r\n"
                         "Content-Type: application/json\r\n"
                         "Content-Length: " + to_string(res.body.size()) + "\r\n"
                         "Connection: close\r\n\r\n" + res.body;
            send(client, out.data(), out.size(), 0);
            close(client);
        }

    public:
        HttpServer(JobScheduler& s) : scheduler(s) {}

        void listenOn(int port) {
            int server = socket(AF_INET, SOCK_STREAM, 0);
            int opt = 1;
            setsockopt(server, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

            sockaddr_in addr{};
            addr.sin_family = AF_INET;
            addr.sin_addr.s_addr = htonl(INADDR_ANY);
            addr.sin_port = htons(port);
            if (::bind(server, (sockaddr*)&addr, sizeof(addr)) < 0 || listen(server, 64) < 0) {
                perror("bind/listen");
                return;
            }
            cout << "Job service listening on port " << port << endl;

            while (true) {
                int client = accept(server, nullptr, nullptr);
                if (client < 0) continue;
                timeval tv{5, 0};
                setsockopt(client, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
                thread(&HttpServer::handleClient, this, client).detach();
            }
        }
};


int main(int argc, char* argv[])
{
    signal(SIGPIPE, SIG_IGN); // don't crash if a client disconnects early
    int port = argc > 1 ? atoi(argv[1]) : 8080;

    JobScheduler scheduler;
    HttpServer server(scheduler);
    server.listenOn(port);
    return 0;
}
