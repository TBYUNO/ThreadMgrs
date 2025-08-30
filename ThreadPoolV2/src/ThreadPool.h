#pragma once
#include <atomic>
#include <condition_variable>
#include <functional>
#include <future>
#include <iostream>
#include <mutex>
#include <queue>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <vector>

namespace ThreadPoolV2 {

// 线程池可选功能标志
enum PoolOption {
    POOL_NONE = 0,           // 无特殊功能
    POOL_PRIORITY = 1 << 0,  // 支持优先级任务队列
    POOL_PAUSE = 1 << 1,     // 支持暂停与恢复
    POOL_DEADLOCK_CHECK = 1 << 2 // 死锁检测
};

// 优先级任务结构体
struct PrioTask {
    std::function<void()> task; // 任务函数
    int priority; // 任务优先级（数值越大优先级越高）
    PrioTask(std::function<void()> t, int p) : task(std::move(t)), priority(p) {}
    // 优先级比较（用于优先级队列）
    bool operator<(const PrioTask& other) const { return priority < other.priority; }
};

/**
 * @brief 线程池类，支持任务异步提交、优先级队列、分块并行、暂停/恢复、死锁检测等功能
 */
class ThreadPool {
public:
    /**
     * @brief 构造线程池对象
     * @param thread_count 线程数量
     * @param options      功能选项（如优先级、暂停、死锁检测）
     */
    ThreadPool(size_t thread_count, int options = POOL_NONE);

    /**
     * @brief 析构线程池对象，安全关闭所有线程
     */
    ~ThreadPool();

    /**
     * @brief Construct a new Thread Pool object (禁止拷贝与移动)
     * 
     */
    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;
    ThreadPool(ThreadPool&&) = delete;
    ThreadPool& operator=(ThreadPool&&) = delete;

    /**
     * @brief 提交普通任务
     * @return future对象，可获取任务结果
     */
    template<class F, class... Args>
    auto submit(F&& f, Args&&... args)
        -> std::future<typename std::invoke_result<F, Args...>::type>;

    /**
     * @brief 提交优先级任务
     * @param priority 优先级（数值越大优先级越高）
     * @return future对象
     */
    template<class F, class... Args>
    auto submit_prio(int priority, F&& f, Args&&... args)
        -> std::future<typename std::invoke_result<F, Args...>::type>;

    /**
     * @brief 并行分块循环
     * @param begin 起始索引
     * @param end   结束索引
     * @param func  循环体函数
     * @param blocks 分块数（默认为线程数）
     */
    template<class Index, class Func>
    void parallel_for(Index begin, Index end, Func&& func, size_t blocks = 0);

    /**
     * @brief 暂停线程池（仅支持设置了 POOL_PAUSE 的池）
     */
    void pause();

    /**
     * @brief 恢复线程池
     */
    void resume();

    /**
     * @brief 等待所有任务完成，支持死锁检测
     */
    void wait_all();

    /**
     * @brief 获取队列中待执行任务数
     */
    size_t tasks_queued() const;

    /**
     * @brief 获取正在运行的任务数
     */
    size_t tasks_running() const;

    /**
     * @brief 获取线程池线程数
     */
    size_t thread_count() const;

private:
    void worker(size_t idx); // 工作线程主循环

    size_t thread_num_;   // 线程数量
    int options_;       // 功能选项
    std::vector<std::thread> threads_;  // 线程容器
    std::atomic<bool> stop_{false}; // 停止标志
    std::atomic<bool> paused_{false}; // 暂停标志
    std::atomic<size_t> running_{0};  // 正在运行任务数

    // 普通队列或优先级队列
    std::queue<std::function<void()>> tasks_;  // 普通任务队列
    std::priority_queue<PrioTask> prio_tasks_;  // 优先级任务队列
    mutable std::mutex mutex_; // 互斥锁
    std::condition_variable cond_;  // 任务通知条件变量
    std::condition_variable cond_done_;   // 任务完成通知条件变量

    // 死锁检测
    static thread_local bool in_pool_thread_;   // 线程局部变量，标记是否在池内线程
};

// 任务提交
template <class F, class... Args>
auto ThreadPool::submit(F &&f, Args &&...args)
    -> std::future<typename std::invoke_result<F, Args...>::type> {
  using Ret = typename std::invoke_result<F, Args...>::type;
  auto task = std::make_shared<std::packaged_task<Ret()>>(
      std::bind(std::forward<F>(f), std::forward<Args>(args)...));
  std::future<Ret> fut = task->get_future();
  {
    std::unique_lock<std::mutex> lock(mutex_);
    if (stop_) {
      throw std::runtime_error("ThreadPool stopped");
    }
    if (options_ & POOL_PRIORITY) {
      prio_tasks_.emplace([task] { (*task)(); }, 0);
    } else {
      tasks_.emplace([task] { (*task)(); });
    }
  }
  cond_.notify_one();
  return fut;
}

// 优先级任务提交
template <class F, class... Args>
auto ThreadPool::submit_prio(int priority, F &&f, Args &&...args)
    -> std::future<typename std::invoke_result<F, Args...>::type> {
  using Ret = typename std::invoke_result<F, Args...>::type;
  auto task = std::make_shared<std::packaged_task<Ret()>>(
      std::bind(std::forward<F>(f), std::forward<Args>(args)...));
  std::future<Ret> fut = task->get_future();
  {
    std::unique_lock<std::mutex> lock(mutex_);
    if (stop_) {
      throw std::runtime_error("ThreadPool stopped");
    }
    prio_tasks_.emplace([task] { (*task)(); }, priority);
  }
  cond_.notify_one();
  return fut;
}

// 并行循环分块
template <class Index, class Func>
void ThreadPool::parallel_for(Index begin, Index end, Func &&func,
                              size_t blocks) {
                                // If blocks is 0, use thread_num_
  blocks = blocks ? blocks : thread_num_;
  // Clamp blocks to valid range
  if (blocks < 1) {
    blocks = 1;
  } else if (blocks > thread_num_) {
    blocks = thread_num_;
  }
  // Calculate block size and distribute iterations
  Index total = end - begin;
  Index block_size = total / blocks;
  Index remain = total % blocks;
  std::vector<std::future<void>> futs;
  Index cur = begin;
  for (size_t idx = 0; idx < blocks; ++idx) {
    // Calculate size for this block
    Index bsize = block_size + (idx < remain ? 1 : 0);
    Index bbegin = cur;
    Index bend = cur + bsize;
    // Submit task for this block
    futs.push_back(submit([bbegin, bend, &func] {
      // Execute loop for this block
      for (Index j = bbegin; j < bend; ++j) {
        func(j);
      }
    }));
    cur = bend;
  }
  for (auto &f : futs) {
    f.get();
  }
}

} // namespace ThreadPoolV2
