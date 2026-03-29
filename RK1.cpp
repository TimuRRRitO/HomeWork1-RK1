#include <iostream>
#include <vector>
#include <mutex>
#include <condition_variable>
#include <atomic>
#include <thread>
#include <random>
#include <chrono>
#include <boost/thread.hpp>

// Task 1: Production process with 3 machines and 5 workers
class ProductionSystem {
private:
    std::vector<bool>& machines;
    std::mutex mtx;
    std::condition_variable cv;
    std::atomic<int> total_operations;
    std::atomic<int> workers_completed;
    const int num_machines;
    const int num_workers;

public:
    ProductionSystem(std::vector<bool>& machines_ref)
        : machines(machines_ref), num_machines(3), num_workers(5), total_operations(0), workers_completed(0) {}

    void worker(int id) {
        std::random_device rd;
        std::mt19937 gen(rd());
        std::uniform_int_distribution<> work_time(1, 3);

        int machine_id = -1;
        {
            std::unique_lock<std::mutex> lock(mtx);
            std::cout << "Worker " << id << " is waiting for a machine...\n";
            cv.wait(lock, [this] {
                for (int i = 0; i < num_machines; ++i) {
                    if (!machines[i]) return true;
                }
                return false;
                });

            for (int i = 0; i < num_machines; ++i) {
                if (!machines[i]) {
                    machines[i] = true;
                    machine_id = i;
                    break;
                }
            }
            std::cout << "Worker " << id << " acquired machine " << machine_id << "\n";
        }

        if (machine_id != -1) {
            int work_duration = work_time(gen);
            std::cout << "Worker " << id << " is working on machine " << machine_id
                << " for " << work_duration << " seconds...\n";
            std::this_thread::sleep_for(std::chrono::seconds(work_duration));

            {
                std::lock_guard<std::mutex> lock(mtx);
                if (machine_id >= 0 && machine_id < num_machines) {
                    machines[machine_id] = false;
                }
                total_operations++;
                std::cout << "Worker " << id << " released machine " << machine_id
                    << ". Total operations: " << total_operations.load() << "\n";
            }
            cv.notify_all();
        }

        workers_completed++;
        std::cout << "Worker " << id << " completed. Workers finished: "
            << workers_completed.load() << "/" << num_workers << "\n";
    }

    void run() {
        std::cout << "\n=== Production System Started ===\n";
        std::cout << "Machines available: " << num_machines << "\n";
        std::cout << "Workers: " << num_workers << "\n\n";

        std::vector<boost::thread*> workers;
        for (int i = 0; i < num_workers; ++i) {
            workers.push_back(new boost::thread(&ProductionSystem::worker, this, i));
        }

        for (auto* w : workers) {
            w->join();
            delete w;
        }

        std::cout << "\n=== Production System Finished ===\n";
        std::cout << "Total operations completed: " << total_operations.load() << "\n\n";
    }
};

// Task 2: Semaphore implementation and warehouse system
class Semaphore {
private:
    std::mutex mtx;
    std::condition_variable cv;
    int count;

public:
    Semaphore(int initial = 0) : count(initial) {}

    void acquire() {
        std::unique_lock<std::mutex> lock(mtx);
        cv.wait(lock, [this] { return count > 0; });
        count--;
    }

    void release() {
        std::unique_lock<std::mutex> lock(mtx);
        count++;
        cv.notify_one();
    }

    int get_count() {
        std::lock_guard<std::mutex> lock(mtx);
        return count;
    }
};

class WarehouseSystem {
private:
    Semaphore* machines_sem;
    std::atomic<int> processed_parts;
    const int total_parts;
    const int num_machines;

public:
    WarehouseSystem(int total, int machines)
        : machines_sem(new Semaphore(machines)), processed_parts(0), total_parts(total), num_machines(machines) {}

    ~WarehouseSystem() {
        delete machines_sem;
    }

    void machine(int id) {
        while (processed_parts.load() < total_parts) {
            std::cout << "Machine " << id << " is waiting for a part...\n";
            machines_sem->acquire();

            int current_part = processed_parts.fetch_add(1);
            if (current_part >= total_parts) {
                std::cout << "Machine " << id << ": no more parts available. Stopping.\n";
                machines_sem->release();
                break;
            }

            std::cout << "Machine " << id << " started processing part " << current_part + 1
                << "/" << total_parts << "\n";

            std::random_device rd;
            std::mt19937 gen(rd());
            std::uniform_int_distribution<> work_time(1, 2);
            int duration = work_time(gen);

            std::this_thread::sleep_for(std::chrono::seconds(duration));

            std::cout << "Machine " << id << " finished processing part " << current_part + 1
                << " (took " << duration << " seconds). Total processed: "
                << processed_parts.load() << "/" << total_parts << "\n";

            machines_sem->release();
        }
    }

    void run() {
        std::cout << "\n=== Warehouse System Started ===\n";
        std::cout << "Total parts to process: " << total_parts << "\n";
        std::cout << "Machines available: " << num_machines << "\n\n";

        std::vector<boost::thread*> machines;
        for (int i = 0; i < num_machines; ++i) {
            machines.push_back(new boost::thread(&WarehouseSystem::machine, this, i));
        }

        for (auto* m : machines) {
            m->join();
            delete m;
        }

        std::cout << "\n=== Warehouse System Finished ===\n";
    }
};

int main() {
    std::vector<bool> machines(3, false);
    ProductionSystem prod_system(machines);
    prod_system.run();

    WarehouseSystem warehouse(10, 3);
    warehouse.run();

    return 0;
}