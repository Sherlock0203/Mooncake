/**
 * Copyright (c) 2026 Alibaba Cloud Computing
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <functional>
#include <mutex>
#include <thread>

namespace mooncake {
namespace st {

// Watchdog of one test case, the counterpart of yuanrong tests/st/kill_timer.h.
// When a case exceeds its budget the onTimeout callback (TearDown) runs first
// so the cluster processes are gone, then the process aborts: a case that
// hangs must never take the rest of the suite down with it.
class KillTimer {
   public:
    KillTimer(int seconds, std::function<void()> onTimeout)
        : onTimeout_(std::move(onTimeout)) {
        thread_ = std::thread([this, seconds]() { ThreadMain(seconds); });
    }

    ~KillTimer() {
        Stop();
        thread_.join();
    }

    KillTimer(const KillTimer &) = delete;
    KillTimer &operator=(const KillTimer &) = delete;

    // Disarms the timer without joining it. Safe to call from the timer thread
    // itself, unlike the destructor, so TearDown() can use it in both the
    // regular and the timeout path.
    void Stop() {
        {
            std::lock_guard<std::mutex> guard(mutex_);
            stop_ = true;
        }
        cond_.notify_all();
    }

   private:
    void ThreadMain(int seconds) {
        std::unique_lock<std::mutex> lock(mutex_);
        if (!cond_.wait_for(lock, std::chrono::seconds(seconds),
                            [this]() { return stop_; })) {
            lock.unlock();
            onTimeout_();
            std::abort();
        }
    }

    std::function<void()> onTimeout_;
    std::mutex mutex_;
    std::condition_variable cond_;
    bool stop_{false};
    std::thread thread_;
};

}  // namespace st
}  // namespace mooncake
