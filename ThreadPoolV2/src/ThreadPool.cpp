#include "ThreadPool.h"

namespace ThreadPoolV2 {

// 死锁检测标志
thread_local bool ThreadPool::in_pool_thread_ = false;

// 构造函数
ThreadPool::ThreadPool(size_t thread_count, int options)
    : thread_num_(thread_count ? thread_count
                               : std::thread::hardware_concurrency()),
      options_(options) {
  for (size_t idx = 0; idx < thread_num_; ++idx) {
    threads_.emplace_back([this, idx] { worker(idx); });
  }
}

// 析构函数
ThreadPool::~ThreadPool() {
  {
    std::unique_lock<std::mutex> lock(mutex_);
    stop_ = true;
    cond_.notify_all();
  }
  for (auto &t : threads_) {
    if (t.joinable()) {
      t.join();
    }
  }
}

// 工作线程主循环
void ThreadPool::worker(size_t idx) {
  // 标记为池内线程
  in_pool_thread_ = true;
  while (true) {
    std::function<void()> task;
    {
      std::unique_lock<std::mutex> lock(mutex_);
      // Wait until there's a task or we're stopping
      cond_.wait(lock, [this] {
        return stop_ || (!(options_ & POOL_PAUSE) || !paused_) &&
                            ((!prio_tasks_.empty()) || (!tasks_.empty()));
      });
      // If stopping and no tasks, exit
      if (stop_) {
        break;
      }
      // If paused, continue waiting
      if ((options_ & POOL_PAUSE) && paused_) {
        continue;
      }
      // Get the next task
      if (options_ & POOL_PRIORITY) {
        if (!prio_tasks_.empty()) {
          task = std::move(prio_tasks_.top().task);
          prio_tasks_.pop();
        }
      } else {
        if (!tasks_.empty()) {
          task = std::move(tasks_.front());
          tasks_.pop();
        }
      }
      // If no task was retrieved, continue
      if (!task) {
        continue;
      }
      // Mark task as running
      ++running_;
    }
    // Execute the task
    task();
    {
      std::unique_lock<std::mutex> lock(mutex_);
      // Mark task as done
      --running_;
      // Notify if all tasks are done
      if (running_ == 0 && tasks_.empty() && prio_tasks_.empty()) {
        cond_done_.notify_all();
      }
    }
  }
  in_pool_thread_ = false;
}

// 暂停与恢复
void ThreadPool::pause() {
  if (options_ & POOL_PAUSE) {
    paused_ = true;
  }
}
void ThreadPool::resume() {
  if (options_ & POOL_PAUSE) {
    paused_ = false;
    cond_.notify_all();
  }
}

// 死锁检测
void ThreadPool::wait_all() {
  if ((options_ & POOL_DEADLOCK_CHECK) && in_pool_thread_) {
    throw std::runtime_error("Deadlock: wait_all called from pool thread!");
  }
  std::unique_lock<std::mutex> lock(mutex_);
  // Wait until all tasks are done
  cond_done_.wait(lock, [this] {
    return running_ == 0 && tasks_.empty() && prio_tasks_.empty();
  });
}

// 任务统计
size_t ThreadPool::tasks_queued() const {
  std::unique_lock<std::mutex> lock(mutex_);
  return tasks_.size() + prio_tasks_.size();
}

size_t ThreadPool::tasks_running() const { return running_; }

size_t ThreadPool::thread_count() const { return threads_.size(); }

} // namespace ThreadPoolV2