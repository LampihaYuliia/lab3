#include <iostream>
#include <thread>
#include <vector>
#include <queue>
#include <functional>
#include <mutex>
#include <condition_variable>
#include <chrono>
#include <string>
#include <random>
#include <map>

using namespace std;

mutex log_mtx;
auto  start_time = chrono::steady_clock::now();

void log(const string& msg) {
    lock_guard<mutex> lock(log_mtx);
    long long ms = chrono::duration_cast<chrono::milliseconds>(
        chrono::steady_clock::now() - start_time).count();
    cout << "[" << ms << " ms] " << msg << "\n";
}

struct Task {
    int id = 0;
    int exec_time = 0;
    function<void()> func;
    chrono::steady_clock::time_point added_time{};
    bool operator<(const Task& other) const { return exec_time > other.exec_time; }
};

struct ThreadInfo { long long wait_ms = 0; int waits = 0; };

class thread_pool {
private:
    priority_queue<Task> q1;
    queue<Task> q2;
    vector<thread> workers1;
    thread worker2;
    thread monitor;
    mutex mtx;
    condition_variable cv;
    bool stop = false;
    bool pauseFlag = false;
    int  next_id = 0;
    long long total_wait_time = 0;
    long long total_exec_time = 0;
    int tasks_done = 0;
    long long q1_total_size = 0;
    long long q2_total_size = 0;
    int q_samples = 0;
    mutex stats_mtx;
    map<thread::id, ThreadInfo> thread_stats;

    void record_wait(long long ms) {
        lock_guard<mutex> lk(stats_mtx);
        ThreadInfo& s = thread_stats[this_thread::get_id()];
        s.wait_ms += ms; s.waits++;
    }

public:
    void initialize() {
        for (int i = 0; i < 3; i++)
            workers1.emplace_back(&thread_pool::worker1, this);
        worker2 = thread(&thread_pool::worker2_func, this);
        monitor = thread(&thread_pool::monitor_func, this);
    }

    void monitor_func() {
        while (true) {
            this_thread::sleep_for(chrono::milliseconds(300));
            unique_lock<mutex> lock(mtx);
            if (stop) return;
            if (pauseFlag) continue;
            priority_queue<Task> temp;
            bool moved = false;
            while (!q1.empty()) {
                Task task = q1.top(); q1.pop();
                long long waited = chrono::duration_cast<chrono::milliseconds>(
                    chrono::steady_clock::now() - task.added_time).count();
                long long limit = (long long)task.exec_time * 2 * 1000;
                if (waited >= limit) {
                    log("Task n." + to_string(task.id) + " waited for =" + to_string(waited) + "ms" +
                        " >= 2 times of duration =" + to_string(limit) + "ms -> Q2");
                    q2.push(task); moved = true;
                }
                else { temp.push(task); }
            }
            q1 = temp;
            if (moved) cv.notify_all();
            q1_total_size += q1.size();
            q2_total_size += q2.size();
            q_samples++;
        }
    }

    void worker1() {
        while (true) {
            unique_lock<mutex> lock(mtx);
            auto ws = chrono::steady_clock::now();
            cv.wait(lock, [this]() { return stop || (!pauseFlag && !q1.empty()); });
            record_wait(chrono::duration_cast<chrono::milliseconds>(chrono::steady_clock::now() - ws).count());
            if (stop && q1.empty()) return;
            if (q1.empty()) continue;
            Task task = q1.top(); q1.pop();
            long long waited = chrono::duration_cast<chrono::milliseconds>(chrono::steady_clock::now() - task.added_time).count();
            total_wait_time += waited;
            log("Q1 start n." + to_string(task.id) + "  duration =" + to_string(task.exec_time) + "s" +
                "  waited for =" + to_string(waited) + "ms");
            lock.unlock();
            task.func();
            total_exec_time += task.exec_time;
            tasks_done++;
            log("   Q1 has done n." + to_string(task.id));
        }
    }

    void worker2_func() {
        while (true) {
            Task task;
            {
                unique_lock<mutex> lock(mtx);
                auto ws = chrono::steady_clock::now();
                cv.wait(lock, [this]() { return stop || (!pauseFlag && !q2.empty()); });
                record_wait(chrono::duration_cast<chrono::milliseconds>(chrono::steady_clock::now() - ws).count());
                if (stop && q2.empty()) return;
                if (q2.empty()) continue;
                task = q2.front(); q2.pop();
                long long waited = chrono::duration_cast<chrono::milliseconds>(
                    chrono::steady_clock::now() - task.added_time).count();
                total_wait_time += waited;
                log("Q2 start n." + to_string(task.id) + " [was moved from Q1]  duration =" + to_string(task.exec_time) + "s" +
                    "  total wait =" + to_string(waited) + "ms");
            }
            task.func();
            total_exec_time += task.exec_time;
            tasks_done++;
            log("   Q2 has done n." + to_string(task.id));
        }
    }

    void add_task() {
        thread_local mt19937 rng(random_device{}());
        thread_local uniform_int_distribution<int> dist(5, 10);
        int dur = dist(rng);
        auto created = chrono::steady_clock::now();
        Task t;
        t.exec_time = dur;
        t.added_time = created;
        { lock_guard<mutex> lock(mtx); t.id = next_id++; }
        t.func = [t]() { this_thread::sleep_for(chrono::seconds(t.exec_time)); };
        { lock_guard<mutex> lock(mtx); q1.push(t); }
        cv.notify_one();
        log("add task n." + to_string(t.id) + "  duration =" + to_string(dur) + "s  ->  Q1");
    }

    void pause() {
        lock_guard<mutex> lock(mtx);
        pauseFlag = true;
        log("    PAUSE");
    }

    void resume() {
        lock_guard<mutex> lock(mtx);
        pauseFlag = false;
        cv.notify_all();
        log("     RESUME");
    }

    void terminate_graceful() {
        { lock_guard<mutex> lock(mtx); stop = true; }
        cv.notify_all();
        log("        GRACEFUL TERMINATE");
    }

    void terminate_now() {
        { lock_guard<mutex> lock(mtx); stop = true; while (!q1.empty()) q1.pop(); while (!q2.empty()) q2.pop(); }
        cv.notify_all();
        log("          IMMEDIATE TERMINATE - queues cleared");
    }

    void join_all() {
        for (auto& t : workers1) if (t.joinable()) t.join();
        if (worker2.joinable()) worker2.join();
        if (monitor.joinable()) monitor.join();
    }

    void print_stats() {
        cout << "\n     STATISTICS \n";
        cout << "Threads created: " << (int)workers1.size() + 2 << "\n";
        cout << "Avg wait time: " << (tasks_done ? total_wait_time / tasks_done : 0) << " ms\n";
        cout << "Avg exec time: " << (tasks_done ? total_exec_time / tasks_done : 0) << " s\n";
        cout << "Avg Q1 size: " << (q_samples ? q1_total_size / q_samples : 0) << "\n";
        cout << "Avg Q2 size: " << (q_samples ? q2_total_size / q_samples : 0) << "\n";
        long long tw = 0; int wc = 0;
        {
            lock_guard<mutex> lk(stats_mtx);
            int i = 1;
            for (map<thread::id, ThreadInfo>::iterator it = thread_stats.begin(); it != thread_stats.end(); ++it, ++i) {
                cout << "Thread " << i << " wait: " << it->second.wait_ms << " ms (" << it->second.waits << " waits)\n";
                tw += it->second.wait_ms; wc += it->second.waits;
            }
        }
        cout << "Avg thread wait: " << (wc ? tw / wc : 0) << " ms per wait\n";
    }
};

int main() {
    const int TEST_SECONDS = 10;
    thread_pool pool;
    pool.initialize();

    auto deadline = chrono::steady_clock::now() + chrono::seconds(TEST_SECONDS);
    vector<thread> producers;
    for (int i = 0; i < 4; i++) {
        producers.emplace_back([&pool, &deadline, i]() {
            while (chrono::steady_clock::now() < deadline) {
                pool.add_task();
                log("(Producer " + to_string(i) + ") added task");
                this_thread::sleep_for(chrono::milliseconds(2000));
            }
            });
    }

    for (auto& t : producers) t.join();

    this_thread::sleep_for(chrono::seconds(5));
    pool.pause();
    this_thread::sleep_for(chrono::seconds(3));
    pool.resume();
    this_thread::sleep_for(chrono::seconds(15));

    pool.terminate_graceful();
    pool.join_all();
    pool.print_stats();
    return 0;
}
