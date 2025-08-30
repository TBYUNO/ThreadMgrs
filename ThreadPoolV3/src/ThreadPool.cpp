#include "ThreadPool.h"

namespace ThreadPoolV3 {

// 死锁检测标志
thread_local bool ThreadPool::in_pool_thread_ = false;

// 构造函数
ThreadPool::ThreadPool(size_t min_threads, size_t max_threads, int options,
                       std::chrono::milliseconds idle_timeout,
                       size_t batch_size)
    : options_(options), idle_timeout_(idle_timeout), batch_size_(batch_size) {
  // 设置默认线程数
  size_t hardware_threads = std::thread::hardware_concurrency();
  if (min_threads == 0) {
    min_threads_ = std::max<size_t>(1, hardware_threads / 2);
  } else {
    min_threads_ = min_threads;
  }

  if (max_threads == 0) {
    max_threads_ = std::max<size_t>(2, hardware_threads);
  } else {
    max_threads_ = max_threads;
  }

  // 确保最小线程数不大于最大线程数
  if (min_threads_ > max_threads_) {
    min_threads_ = max_threads_;
  }

  thread_num_ = min_threads_;
  shard_count_ = max_threads_; // 分片数等于最大线程数

  // 初始化分片队列和锁
  task_shards_.reserve(shard_count_); // 预分配空间，避免扩容
  prio_task_shards_.reserve(shard_count_);
  for (size_t idx = 0; idx < shard_count_; ++idx) {
    task_shards_.emplace_back(); // 默认构造队列，无移动操作
    prio_task_shards_.emplace_back();
  }
  // 使用 unique_ptr 包装 mutex，解决不可移动问题
  shard_mutexes_ = std::vector<std::mutex>(shard_count_);

  // 创建初始线程
  for (size_t idx = 0; idx < min_threads_; ++idx) {
    threads_.emplace_back(&ThreadPool::worker, this, idx);
  }

  // 设置默认异常处理器
  exception_handler_ = [](const std::exception &e, const std::string &task_id) {
    std::cerr << "[ThreadPool] Task " << task_id << " failed: " << e.what()
              << std::endl;
  };
}

// 析构函数
ThreadPool::~ThreadPool() {
  {
    std::unique_lock<std::mutex> lock(thread_mgmt_mutex_);
    stop_ = true;
    cond_.notify_all();
  }

  for (auto &t : threads_) {
    if (t.joinable()) {
      t.join();
    }
  }
}

// 获取下一个分片索引
size_t ThreadPool::get_next_shard(size_t current_idx) const {
  return (current_idx + 1) % shard_count_;
}

// 尝试从其他分片偷取任务
bool ThreadPool::try_steal_task(size_t idx, std::function<void()> &task) {
  // 尝试从其他分片偷取任务，使用简单的轮询策略
  for (size_t i = 0; i < shard_count_; ++i) {
    size_t target_shard = get_next_shard(idx + i);
    if (target_shard == idx)
      continue; // 跳过自己的分片

    std::unique_lock<std::mutex> lock(shard_mutexes_[target_shard],
                                      std::try_to_lock);
    if (!lock)
      continue;

    // 优先偷取优先级任务
    if (options_ & POOL_PRIORITY && !prio_task_shards_[target_shard].empty()) {
      task = std::move(prio_task_shards_[target_shard].top().task);
      prio_task_shards_[target_shard].pop();
      return true;
    }

    // 偷取普通任务
    if (!task_shards_[target_shard].empty()) {
      task = std::move(task_shards_[target_shard].front());
      task_shards_[target_shard].pop();
      return true;
    }
  }
  return false;
}

std::string ThreadPool::generate_task_id() {
  return "task-" + std::to_string(task_id_generator_++);
}

// 工作线程主循环
void ThreadPool::worker(size_t idx) {
  in_pool_thread_ = true;
  auto last_task_time = std::chrono::steady_clock::now();
  idle_threads_++;

  while (true) {
    std::vector<std::function<void()>> batch_tasks;
    bool has_task = false;

    // 尝试获取批量任务
    {
      std::unique_lock<std::mutex> lock(shard_mutexes_[idx]);

      // 检查是否有任务可执行
      bool has_prio_task =
          (options_ & POOL_PRIORITY) && !prio_task_shards_[idx].empty();
      bool has_normal_task = !task_shards_[idx].empty();

      if (has_prio_task || has_normal_task) {
        // 批量获取任务
        size_t fetched = 0;
        while (fetched < batch_size_) {
          if (has_prio_task) {
            batch_tasks.emplace_back(
                std::move(prio_task_shards_[idx].top().task));
            prio_task_shards_[idx].pop();
            has_prio_task = !prio_task_shards_[idx].empty();
          } else if (has_normal_task) {
            batch_tasks.emplace_back(std::move(task_shards_[idx].front()));
            task_shards_[idx].pop();
            has_normal_task = !task_shards_[idx].empty();
          } else {
            break;
          }
          fetched++;
        }

        has_task = true;
      }
    }

    // 如果没有任务，尝试偷取其他分片的任务
    if (!has_task) {
      std::function<void()> stolen_task;
      if (try_steal_task(idx, stolen_task)) {
        batch_tasks.emplace_back(std::move(stolen_task));
        has_task = true;
      }
    }

    // 执行任务
    if (has_task) {
      last_task_time = std::chrono::steady_clock::now();
      idle_threads_--;
      running_++;

      // 执行批量任务
      for (auto &task : batch_tasks) {
        task();
      }

      running_--;
      idle_threads_++;

      // 通知可能等待的线程
      std::unique_lock<std::mutex> lock(thread_mgmt_mutex_);
      if (running_ == 0) {
        bool all_empty = true;
        for (size_t i = 0; i < shard_count_; ++i) {
          if (!task_shards_[i].empty() || !prio_task_shards_[i].empty()) {
            all_empty = false;
            break;
          }
        }
        if (all_empty) {
          cond_done_.notify_all();
        }
      }
    } else {
      // 没有任务，检查是否需要退出
      if (stop_) {
        break;
      }

      // 检查是否需要暂停
      if ((options_ & POOL_PAUSE) && paused_) {
        std::unique_lock<std::mutex> lock(thread_mgmt_mutex_);
        cond_.wait(lock, [this]() { return !paused_ || stop_; });
        last_task_time = std::chrono::steady_clock::now();
        continue;
      }

      // 检查是否需要销毁空闲线程
      auto idle_time = std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now() - last_task_time);

      if (threads_.size() > min_threads_ && idle_time > idle_timeout_) {
        if (threads_.size() <= min_threads_) {
          continue;
        }
        // 销毁当前线程
        std::unique_lock<std::mutex> mgmt_lock(thread_mgmt_mutex_);
        auto it = std::find_if(
            threads_.begin(), threads_.end(), [this](const std::thread &t) {
              return t.get_id() == std::this_thread::get_id();
            });

        if (it != threads_.end()) {
          threads_.erase(it);
          break;
        }
      } else {
        // 等待新任务
        std::unique_lock<std::mutex> lock(thread_mgmt_mutex_);
        cond_.wait_for(lock, std::chrono::milliseconds(100));
      }
    }
  }

  idle_threads_--;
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

// 等待所有任务完成
void ThreadPool::wait_all() {
  if ((options_ & POOL_DEADLOCK_CHECK) && in_pool_thread_) {
    throw std::runtime_error("Deadlock: wait_all called from pool thread!");
  }

  std::unique_lock<std::mutex> lock(thread_mgmt_mutex_);
  cond_done_.wait(lock, [this]() {
    if (running_ != 0)
      return false;

    // 检查所有队列是否为空
    for (size_t i = 0; i < shard_count_; ++i) {
      if (!task_shards_[i].empty() || !prio_task_shards_[i].empty()) {
        return false;
      }
    }
    return true;
  });
}

// 任务统计
size_t ThreadPool::tasks_queued() const {
  size_t count = 0;
  for (size_t idx = 0; idx < shard_count_; ++idx) {
    std::unique_lock<std::mutex> lock(
        const_cast<std::mutex &>(shard_mutexes_[idx]));
    count += task_shards_[idx].size() + prio_task_shards_[idx].size();
  }
  return count;
}

size_t ThreadPool::tasks_running() const { return running_; }

size_t ThreadPool::thread_count() const {
  std::unique_lock<std::mutex> lock(
      const_cast<std::mutex &>(thread_mgmt_mutex_));
  return threads_.size();
}

// 设置异常处理器
void ThreadPool::set_exception_handler(
    std::function<void(const std::exception &, const std::string &)> handler) {
  if (handler) {
    exception_handler_ = std::move(handler);
  }
}

// 获取统计信息
ThreadPoolMetrics ThreadPool::get_metrics() const {
  ThreadPoolMetrics metrics;
  metrics.total_tasks_submitted = total_tasks_submitted_;
  metrics.total_tasks_completed = total_tasks_completed_;
  metrics.total_tasks_failed = total_tasks_failed_;
  metrics.current_running_tasks = running_;

  // 计算当前线程数
  {
    std::unique_lock<std::mutex> lock(
        const_cast<std::mutex &>(thread_mgmt_mutex_));
    metrics.current_thread_count = threads_.size();
  }

  // 计算队列任务数
  metrics.current_queued_tasks = tasks_queued();

  // 计算平均任务执行时间
  if (total_tasks_completed_ > 0) {
    metrics.avg_task_duration = std::chrono::milliseconds(
        total_task_duration_us_ / total_tasks_completed_ / 1000);
  }

  return metrics;
}

void ThreadPool::ensure_min_threads() {
  std::unique_lock<std::mutex> lock(thread_mgmt_mutex_);
  // 若当前线程数小于最小线程数，创建新线程
  while (threads_.size() < min_threads_) {
    threads_.emplace_back(&ThreadPool::worker, this,
                          threads_.size() % shard_count_);
  }
}

} // namespace ThreadPoolV3
