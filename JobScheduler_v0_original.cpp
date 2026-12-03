
#include <iostream>
#include <string>
#include <functional>
#include <queue>
#include <thread>
#include <unordered_map>
#include <stdexcept>
#include <chrono>
using namespace std;

enum class PRIORITY {
    LOW,
    MEDIUM,
    HIGH
};

enum class STATUS {
    PENDING,
    RUNNING,
    COMPLETED
};

class Job {
    public:
    int jobId;
    PRIORITY priority;
    string jobName;
    STATUS status;
    function<void()> jobFunction;

    bool operator < (const Job& other) const {
        return static_cast<int>(priority) < static_cast<int>(other.priority);
    }
    Job() : jobId(0), priority(PRIORITY::LOW), jobName(""), status(STATUS::PENDING), jobFunction(nullptr) {}
    Job(int id, PRIORITY prio, const string& name, function<void()> func)
        : jobId(id), priority(prio), jobName(name), jobFunction(func) {
            status = STATUS::PENDING;
        }

    Job(const Job& other)
        : jobId(other.jobId), priority(other.priority), jobName(other.jobName), status(other.status), jobFunction(other.jobFunction) {}
};


class JobScheduler {
    private:
        priority_queue<Job> jobQueue;
        unordered_map<int, Job> jobMap; // to keep track of jobs by their ID
        bool isRunning = false;
        thread executeThread;
    public:

    JobScheduler() {
       isRunning = true;
       executeThread = thread(&JobScheduler::executeJob, this);
       // this->executeJob();

    }

    ~JobScheduler() {
        isRunning = false;
        if (executeThread.joinable()) {
            executeThread.join();
        }
    }

    int addJob(Job& job){
        if(jobMap.find(job.jobId) != jobMap.end()){
            throw invalid_argument("Job ID already exists");
        }
        job.status = STATUS::PENDING;
        jobQueue.push(job);
        jobMap[job.jobId] = job;
        return 0;
    }

    STATUS getStatus(int jobId){
        if(jobMap.find(jobId) == jobMap.end()){
            throw invalid_argument("Job ID not found");
        }
        return jobMap[jobId].status;
    }

    // private:
        void executeJob() {
            while(isRunning){
                while(!jobQueue.empty()){
                    Job job = jobQueue.top(); jobQueue.pop();

                    job.status = STATUS::RUNNING;
                    cout<<"job "<<job.jobId<<" status: "<<(int)job.status<<"\n";
                    auto t = thread([job](){
                        job.jobFunction();
                    });
                    t.join();
                    job.status = STATUS::COMPLETED;
                }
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

    return 0;
}