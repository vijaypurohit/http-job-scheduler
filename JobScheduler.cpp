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

class Job {
public:
    int id = 0;
    string jobName;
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
    Job() = default;
    Job(int id, PRIORITY prio, string name, function<void()> func)
        : id(id), jobName(std::move(name)), priority(prio), callback(std::move(func)) {}
};

class JobScheduler {
    private:
        priority_queue<Job> jobQueue;
        unordered_map<int, Job> jobMap; // to keep track of jobs by their ID
        bool is_running = false;
        thread worker_thread;
        mutex mtx;              // protects jobQueue, jobMap, is_running
        condition_variable cv;  // wakes the worker when a job is added / on shutdown
        long nextSequence = 0;
    public:

    JobScheduler() {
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
    }

    int addJob(Job job){ // by value: caller's Job is not modified
        int id = job.id;
        {
            lock_guard<mutex> lock(mtx);
            if(jobMap.find(id) != jobMap.end()){
                throw invalid_argument("Job ID already exists");
            }
            job.status = STATUS::PENDING;
            job.sequence = nextSequence++;
            jobMap.emplace(id, job);
            jobQueue.push(std::move(job));
        }
        cv.notify_one();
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

    private:
        void executeJob() {
            unique_lock<mutex> lock(mtx);
            while(true) {
                // "Sleep until there's a reason to wake up: either a job has arrived, or the scheduler is shutting down."
                cv.wait(lock, [this]{ return !is_running || !jobQueue.empty(); });
                if(jobQueue.empty()) break; // stopped and nothing left to run

                Job job = jobQueue.top(); jobQueue.pop();
                jobMap.at(job.id).status = STATUS::RUNNING;
                cout<<"job "<<job.id<<" status: "<<(int)STATUS::RUNNING<<"\n";

                STATUS currentStatus = STATUS::FAILED; // overwritten below
                lock.unlock();          // don't hold the lock while the job runs
                try {
                    if (job.callback) job.callback();
                    currentStatus = STATUS::COMPLETED;
                } catch (const exception& e) {
                    cerr << "Job " << job.id << " failed: " << e.what() << endl;
                } catch (...) {
                    cerr << "Job " << job.id << " failed with unknown exception." << endl;
                }
                lock.lock();

                jobMap.at(job.id).status = currentStatus;
            }
        }
};

int main()
{
    Job job3(3,
            PRIORITY::LOW,
            "Job 3",
            [](){ cout << "Executing Job 3 LOW" << endl; }
        );
    Job job2(2,
            PRIORITY::MEDIUM,
            "Job 2",
            [](){ cout << "Executing Job 2 MEDIUM" << endl; });
    Job job1(1,
            PRIORITY::HIGH,
            "Job 1",
            [](){ cout << "Executing Job 1 HIGH" << endl; });

    JobScheduler scheduler;
    scheduler.addJob(job3);
    scheduler.addJob(job2);
    scheduler.addJob(job1);

    std::this_thread::sleep_for(std::chrono::seconds(1));
    for (int id : {1, 2, 3}) {
        cout << "job " << id << " final status: " << (int)scheduler.getStatus(id) << "\n";
    }
    return 0;
}
