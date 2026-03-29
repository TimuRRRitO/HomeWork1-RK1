#include <iostream>
#include <fstream>
#include <vector>
#include <string>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <atomic>
#include <chrono>
#include <random>
#include <queue>
#include <functional>
#include <iomanip>
#include <sstream>
#include <boost/thread.hpp>


std::atomic<int> files_processed_count(0);

struct FileStats {
    std::string filename;
    int word_count;
    int char_count;
};

FileStats process_file(const std::string& filename) {
    std::ifstream file(filename);
    if (!file.is_open()) {
        return { filename, -1, -1 };
    }

    std::string content((std::istreambuf_iterator<char>(file)),
        std::istreambuf_iterator<char>());
    file.close();

    int words = 0;
    int chars = content.length();
    bool in_word = false;

    for (char c : content) {
        if (std::isspace(c)) {
            if (in_word) {
                words++;
                in_word = false;
            }
        }
        else {
            in_word = true;
        }
    }
    if (in_word) words++;

    std::string output_filename = "processed_" + filename;
    std::ofstream outfile(output_filename);
    if (outfile.is_open()) {
        outfile << "Words: " << words << "\nCharacters: " << chars << "\n";
        outfile.close();
    }

    return { filename, words, chars };
}

void worker_thread(std::queue<std::string>& task_queue,
    std::mutex& queue_mutex,
    std::condition_variable& cv,
    std::atomic<bool>& done) {
    while (true) {
        std::string filename;
        {
            std::unique_lock<std::mutex> lock(queue_mutex);
            cv.wait(lock, [&] { return !task_queue.empty() || done.load(); });
            if (done.load() && task_queue.empty()) {
                break;
            }
            filename = task_queue.front();
            task_queue.pop();
        }

        FileStats stats = process_file(filename);
        if (stats.word_count >= 0) {
            files_processed_count++;
            std::cout << "Processed: " << stats.filename
                << " (words: " << stats.word_count
                << ", chars: " << stats.char_count << ")\n";
        }
    }
}

void run(const std::vector<std::string>& filenames) {
    auto start_time = std::chrono::high_resolution_clock::now();

    std::queue<std::string> task_queue;
    std::mutex queue_mutex;
    std::condition_variable cv;
    std::atomic<bool> done(false);

    for (const auto& f : filenames) {
        task_queue.push(f);
    }

    const int num_threads = 2;
    std::vector<boost::thread> threads;

    for (int i = 0; i < num_threads; ++i) {
        threads.emplace_back(worker_thread,
            std::ref(task_queue),
            std::ref(queue_mutex),
            std::ref(cv),
            std::ref(done));
    }

    {
        std::lock_guard<std::mutex> lock(queue_mutex);
        done = true;
    }
    cv.notify_all();

    for (auto& t : threads) {
        t.join();
    }

    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time);

    std::cout << "\nTotal files processed: " << files_processed_count.load() << "\n";
    std::cout << "Total execution time: " << duration.count() << " ms\n";
}

int main() {
    std::vector<std::string> files = { "data1.txt", "data2.txt", "data3.txt" };

    std::ofstream test_file1("data1.txt");
    test_file1 << "Civility vicinity graceful is it at. Improve up at to on mention perhaps raising. Way building not get formerly her peculiar. Up uncommonly prosperous sentiments simplicity acceptance to so. Reasonable appearance companions oh by remarkably me invitation understood. Pursuit elderly ask perhaps all.";
    test_file1.close();

    std::ofstream test_file2("data2.txt");
    test_file2 << "Indulgence announcing uncommonly met she continuing two unpleasing terminated. Now busy say down the shed eyes roof paid her. Of shameless collected suspicion existence in. Share walls stuff think but the arise guest. Course suffer to do he sussex it window advice. Yet matter enable misery end extent common men should. Her indulgence but assistance favourable cultivated everything collecting";
    test_file2.close();

    std::ofstream test_file3("data3.txt");
    test_file3 << "Another journey chamber way yet females man. Way extensive and dejection get delivered deficient sincerity gentleman age. Too end instrument possession contrasted motionless. Calling offence six joy feeling. Coming merits and was talent enough far. Sir joy northward sportsmen education. Discovery incommode earnestly no he commanded if. Put still any about manor heard.";
    test_file3.close();

    run(files);

    return 0;
}