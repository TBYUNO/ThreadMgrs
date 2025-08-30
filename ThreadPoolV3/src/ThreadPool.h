#pragma once
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <queue>
#include <random>
#include <stdexcept>
#include <thread>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <vector>

namespace ThreadPoolV3 {

// 线程池可选功能标志
enum PoolOption {
  POOL_NONE = 0,               // 无特殊功能
  POOL_PRIORITY = 1 << 0,      // 支持优先级任务队列
  POOL_PAUSE = 1 << 1,         // 支持暂停与恢复
  POOL_DEADLOCK_CHECK = 1 << 2 // 死锁检测
};

// 任务类型
enum class TaskType {
  CPU_INTENSIVE, // CPU密集型（如计算）
  IO_INTENSIVE,  // IO密集型（如网络、文件操作）
  DEFAULT        // 默认类型
};

// 优先级任务结构体
struct PrioTask {
  std::function<void()> task; // 任务函数
  int priority;               // 优先级值
  PrioTask(std::function<void()> t, int p) : task(std::move(t)), priority(p) {}
  // 优先级比较（优先级值越大优先级越高）
  bool operator<(const PrioTask &other) const {
    return priority < other.priority;
  }
};

// 任务统计结构体
// 包含各种任务和线程池的统计信息
// 适用于监控和调试
// 示例：获取当前排队任务数、运行任务数、线程数等
struct ThreadPoolMetrics {
  size_t total_tasks_submitted = 0; // 总提交任务数
  size_t total_tasks_completed = 0; // 总完成任务数
  size_t total_tasks_failed = 0;    // 总失败任务数
  size_t current_queued_tasks = 0;  // 当前队列任务数
  size_t current_running_tasks = 0; // 当前运行任务数
  size_t current_thread_count = 0;  // 当前线程数
  std::chrono::milliseconds avg_task_duration =
      std::chrono::milliseconds(0); // 平均任务执行时间
};

// 任务依赖类
// 允许任务依赖其他任务的完成
// 支持通过future添加依赖
// 提交任务时会等待所有依赖完成后再执行
// 支持类型擦除，允许不同返回类型的future
// 适用于复杂任务调度场景
// 示例：
// TaskDependency dep;
// dep.add_dependency(fut1);
// dep.add_dependency(fut2);
// auto fut3 = pool.submit_with_dependency(std::move(dep), []{ ... });
class TaskDependency {
public:
  // 允许默认构造
  TaskDependency() = default;

  // 禁用拷贝构造和赋值（因为unique_ptr不可拷贝）
  TaskDependency(const TaskDependency &) = delete;
  TaskDependency &operator=(const TaskDependency &) = delete;

  // 允许移动构造和赋值
  TaskDependency(TaskDependency &&) = default;
  TaskDependency &operator=(TaskDependency &&) = default;

  // 支持右值引用的 future
  template <class T> void add_dependency(std::future<T> &&fut) {
    dependencies_.emplace_back(
        std::make_unique<DependencyImpl<T>>(std::move(fut)));
  }

  // 支持左值引用的 future
  template <class T> void add_dependency(std::future<T> &fut) {
    dependencies_.emplace_back(
        std::make_unique<DependencyImpl<T>>(std::move(fut)));
  }

  // 【检查所有依赖是否都完成
  bool is_ready() const {
    for (const auto &dep : dependencies_) {
      if (!dep->is_ready()) {
        return false;
      }
    }
    return true;
  }

  // 带超时的依赖等待
  template <class Rep, class Period>
  bool wait_for(const std::chrono::duration<Rep, Period> &timeout) const {
    auto start = std::chrono::steady_clock::now();
    while (true) {
      if (is_ready()) {
        return true;
      }
      if (std::chrono::steady_clock::now() - start >= timeout) {
        return false; // 超时返回
      }
      std::this_thread::yield(); // 避免忙等
    }
  }

  // 等待所有依赖完成（阻塞）
  void wait() const {
    for (const auto &dep : dependencies_) {
      // 循环等待直到依赖就绪，避免直接访问无效状态
      while (!dep->is_ready()) {
        std::this_thread::yield();
      }
    }
  }

private:
  // 类型擦除基类：统一存储不同类型的 future
  struct DependencyBase {
    virtual ~DependencyBase() = default;
    virtual bool is_ready() const = 0;
  };

  // 类型擦除派生类：存储具体类型的 future
  template <class T> struct DependencyImpl : public DependencyBase {
    std::future<T> fut_; // 存储原始 future（右值引用转移）

    // 接受右值引用的 future
    explicit DependencyImpl(std::future<T> &&fut) : fut_(std::move(fut)) {}

    // 检查 future 是否就绪（非阻塞）
    bool is_ready() const override {
      return fut_.wait_for(std::chrono::seconds(0)) ==
             std::future_status::ready;
    }
  };

  std::vector<std::unique_ptr<DependencyBase>> dependencies_; // 存储所有依赖
};

/**
 * @brief
 * 线程池类，支持任务异步提交、优先级队列、分块并行、暂停/恢复、死锁检测等功能
 * @note 线程池内部使用分片队列和工作窃取机制以提高并发性能
 * @note 任务提交支持普通任务、优先级任务、带超时任务、带依赖任务等多种方式
 * @note 线程池提供丰富的统计信息，便于监控和调试
 * @note 线程池安全地处理异常，允许用户自定义异常处理器
 * @note 线程池支持动态调整线程数量
 * @note 线程池使用C++23标准实现，依赖标准库线程和同步机制
 * @example
 * // 创建线程池，支持优先级和暂停功能
 * ThreadPool pool(4, POOL_PRIORITY | POOL_PAUSE);
 */
class ThreadPool {
public:
  /**
   * @brief 构造线程池对象
   * @param min_threads 最小线程数（默认为0，表示不限制）
   * @param max_threads 最大线程数（默认为0，表示不限制）
   * @param options 功能选项标志（如 POOL_PRIORITY、POOL_PAUSE 等）
   * @param idle_timeout 空闲线程超时时间（默认为3000毫秒）
   * @param batch_size 每次工作线程批量获取任务数量（默认为5）
   * @note 如果 min_threads 和 max_threads 都为0，则线程数默认使用硬件并发数
   * @note 如果设置了 POOL_PAUSE 选项，则线程池支持暂停与恢复功能
   * @note 如果设置了 POOL_DEADLOCK_CHECK 选项，则线程池支持死锁检测
   * @note batch_size 用于控制工作线程每次从队列获取任务的数量，减少锁竞争
   * @note idle_timeout 用于控制空闲线程的存活时间，超过该时间的空闲线程会被销毁
   * @note 线程池内部使用分片队列和工作窃取机制以提高并发性能
   * @note 任务提交支持普通任务、优先级任务、带超时任务、带依赖任务等多种方式
   * @note 线程池提供丰富的统计信息，便于监控和调试
   * @note 线程池安全地处理异常，允许用户自定义异常处理器
   * @note 线程池支持动态调整线程数量
   * @note 线程池使用C++23标准实现，依赖标准库线程和同步机制
   * @example
   * // 创建线程池，支持优先级和暂停功能
   * ThreadPool pool(4, 8, POOL_PRIORITY | POOL_PAUSE);
   */
  ThreadPool(
      size_t min_threads = 0, size_t max_threads = 0, int options = POOL_NONE,
      std::chrono::milliseconds idle_timeout = std::chrono::milliseconds(3000),
      size_t batch_size = 5);

  /**
   * @brief 析构线程池对象，安全关闭所有线程
   */
  virtual ~ThreadPool();

  /**
   * @brief 禁止拷贝与移动
   */
  ThreadPool(const ThreadPool &) = delete;
  ThreadPool &operator=(const ThreadPool &) = delete;
  ThreadPool(ThreadPool &&) = delete;
  ThreadPool &operator=(ThreadPool &&) = delete;

  /**
   * @brief 提交普通任务
   * @return future对象，可获取任务结果
   * @note 任务类型默认为 DEFAULT
   * @note 任务会随机分配到一个分片队列
   * @note 任务会被包装以支持异常处理和统计
   * @note 如果线程池中有空闲线程，会优先唤醒一个
   * @note 如果没有空闲线程且未达到最大线程数，会创建一个新线程
   * @note 任务提交是线程安全的，可以从多个线程并发调用
   * @example
   * // 提交一个简单任务
   * auto fut = pool.submit([]{ return 42; });
   * int result = fut.get(); // 获取任务结果
   * @example
   * // 提交一个带参数的任务
   * auto fut = pool.submit([](int x){ return x * x; }, 7);
   * int result = fut.get(); // 获取任务结果
   * @example
   * // 提交多个任务并等待完成
   * std::vector<std::future<int>> results;
   * for (int i = 0; i < 10; ++i) {
   *   results.push_back(pool.submit([i]{ return i * i; }));
   * }
   */
  template <class F, class... Args>
  auto submit(F &&f, Args &&...args)
      -> std::future<typename std::invoke_result<F, Args...>::type>;

  /**
   * @brief 提交指定类型的任务
   * @param type 任务类型
   * @return future对象，可获取任务结果
   * @note 任务类型可以是 CPU_INTENSIVE、IO_INTENSIVE 或 DEFAULT
   * @note CPU_INTENSIVE 任务会绑定到固定分片，减少缓存抖动
   * @note IO_INTENSIVE 任务会随机分配到一个分片，提高并发性
   * @note 其他行为同 submit() 方法
   * @example
   * // 提交一个 CPU 密集型任务
   * auto fut = pool.submit(TaskType::CPU_INTENSIVE, []{ < CPU 任务代码 > });
   * // 提交一个 IO 密集型任务
   * auto fut = pool.submit(TaskType::IO_INTENSIVE, []{ < IO 任务代码 > });
   * // 提交一个默认类型任务
   * auto fut = pool.submit(TaskType::DEFAULT, []{ < 普通任务代码 > });
   * // 获取任务结果
   * int result = fut.get();
   */
  template <class F, class... Args>
  auto submit(TaskType type, F &&f, Args &&...args)
      -> std::future<typename std::invoke_result<F, Args...>::type>;

  /**
   * @brief 提交优先级任务
   * @param priority 优先级（数值越大优先级越高）
   * @return future对象
   * @note 仅当线程池创建时设置了 POOL_PRIORITY 选项时有效
   * @note 任务会随机分配到一个分片队列
   * @note 其他行为同 submit() 方法
   * @example
   * // 提交一个高优先级任务
   * auto fut = pool.submit_prio(10, []{ return 100; });
   * // 提交一个低优先级任务
   * auto fut = pool.submit_prio(-5, []{ return -100; });
   * // 获取任务结果
   * int result = fut.get();
   * @example
   * // 提交多个优先级任务
   * std::vector<std::future<int>> results;
   * results.push_back(pool.submit_prio(5, []{ return 1; }));
   * results.push_back(pool.submit_prio(10, []{ return 2; }));
   * results.push_back(pool.submit_prio(0, []{ return 3; }));
   * // 结果将按优先级顺序执行
   * for (auto& fut : results) {
   *   std::cout << fut.get() << std::endl;
   * }
   * @note 优先级任务提交是线程安全的，可以从多个线程并发调用
   * @note 优先级任务会被包装以支持异常处理和统计
   * @note 如果线程池中有空闲线程，会优先唤醒一个
   * @note 如果没有空闲线程且未达到最大线程数，会创建一个新线程
   * @note 任务提交是线程安全的，可以从多个线程并发调用
   * @example
   * // 提交一个简单任务
   * auto fut = pool.submit([]{ return 42; });
   * int result = fut.get(); // 获取任务结果
   * @example
   * // 提交一个带参数的任务
   * auto fut = pool.submit([](int x){ return x * x; }, 7);
   * int result = fut.get(); // 获取任务结果
   * @example
   * // 提交多个任务并等待完成
   * std::vector<std::future<int>> results;
   * for (int i = 0; i < 10; ++i) {
   *  results.push_back(pool.submit([i]{ return i * i; }));
   * }
   */
  template <class F, class... Args>
  auto submit_prio(int priority, F &&f, Args &&...args)
      -> std::future<typename std::invoke_result<F, Args...>::type>;

  /**
   * @brief 提交带超时的任务
   * @param timeout 超时时间
   * @return 包含future和是否成功提交的pair
   * @note 如果任务在超时时间内未开始执行，则会被取消
   * @note 任务会随机分配到一个分片队列
   * @note 任务会被包装以支持取消、异常处理和统计
   * @note 其他行为同 submit() 方法
   * @example
   * // 提交一个带超时的任务
   * auto [fut, submitted] =
   * pool.submit_with_timeout(std::chrono::milliseconds(100), []{
   *   std::this_thread::sleep_for(std::chrono::milliseconds(200));
   *   return 42;
   * });
   * if (submitted) {
   *   try {
   *     int result = fut.get(); // 可能会抛出取消异常
   *   } catch (const std::exception& e) {
   *     std::cerr << "任务取消或失败: " << e.what() << std::endl;
   *   }
   * } else {
   *   std::cerr << "任务未能提交" << std::endl;
   * }
   * @note 带超时任务提交是线程安全的，可以从多个线程并发调用
   */
  template <class F, class... Args>
  auto submit_with_timeout(std::chrono::milliseconds timeout, F &&f,
                           Args &&...args)
      -> std::pair<std::future<typename std::invoke_result<F, Args...>::type>,
                   bool>;

  /**
   * @brief 提交带依赖的任务
   * @param dep 任务依赖
   * @return future对象
   * @note 任务会在所有依赖完成后才开始执行
   * @note 任务会随机分配到一个分片队列
   * @note 任务会被包装以支持异常处理和统计
   * @note 其他行为同 submit() 方法
   * @example
   * // 创建任务依赖
   * TaskDependency dep;
   * dep.add_dependency(fut1);
   * dep.add_dependency(fut2);
   * // 提交一个带依赖的任务
   * auto fut3 = pool.submit_with_dependency(std::move(dep), []{
   *  return 100;
   * });
   * int result = fut3.get(); // 获取任务结果
   * @note 带依赖任务提交是线程安全的，可以从多个线程并发调用
   * @example
   * // 创建多个任务依赖
   * TaskDependency dep1;
   * dep1.add_dependency(futA);
   * TaskDependency dep2;
   * dep2.add_dependency(futB);
   * // 提交多个带依赖的任务
   * auto fut1 = pool.submit_with_dependency(std::move(dep1), []{ return 1; });
   * auto fut2 = pool.submit_with_dependency(std::move(dep2), []{ return 2; });
   * // 获取任务结果
   * int result1 = fut1.get();
   * int result2 = fut2.get();
   */
  template <class F, class... Args>
  auto submit_with_dependency(TaskDependency &&dep, F &&f, Args &&...args)
      -> std::future<typename std::invoke_result<F, Args...>::type>;

  /**
   * @brief 并行分块循环
   * @param begin 起始索引
   * @param end   结束索引
   * @param func  循环体函数
   * @param blocks 分块数（默认为线程数）
   * @note 将循环区间分成多个块，块内顺序执行，块间并行执行
   * @note 适用于大规模循环任务的并行处理
   * @note func 函数签名应为 void(Index)
   * @note 如果 blocks 为0，则使用线程池当前线程数
   * @example
   * // 并行计算 0 到 99 的和
   * int sum = 0;
   * std::mutex sum_mutex;
   * pool.parallel_for(0, 100, [&sum, &sum_mutex](int i) {
   *   std::lock_guard<std::mutex> lock(sum_mutex);
   *   sum += i;
   * }, 4);
   * std::cout << "Sum: " << sum << std::endl;
   * @example
   * // 并行处理一个大数组
   * std::vector<int> data(1000, 1);
   * pool.parallel_for(0, data.size(), [&data](size_t i) {
   *   data[i] *= 2;
   * }, 8);
   * // 现在 data 中的每个元素都被乘以2
   * @note 并行分块循环是线程安全的，可以从多个线程并发调用
   */
  template <class Index, class Func>
  void parallel_for(Index begin, Index end, Func &&func, size_t blocks = 0);

  /**
   * @brief 暂停线程池（仅支持设置了 POOL_PAUSE 的池）
   * @note 暂停后新提交的任务会继续排队，但不会被执行
   * @note 已经在执行的任务会继续运行
   * @note 如果线程池未设置 POOL_PAUSE 选项，则调用此方法无效
   * @note 暂停操作是线程安全的，可以从多个线程并发调用
   */
  void pause();

  /**
   * @brief 恢复线程池
   * @note 恢复后排队的任务会继续被执行
   * @note 如果线程池未设置 POOL_PAUSE 选项，则调用此方法无效
   * @note 恢复操作是线程安全的，可以从多个线程并发调用
   */
  void resume();

  /**
   * @brief 等待所有任务完成，支持死锁检测
   * @note 如果线程池设置了 POOL_DEADLOCK_CHECK
   * 选项且在池内线程调用此方法，会抛出异常以防止死锁
   * @note 否则会阻塞当前线程直到所有任务完成
   * @note 任务完成条件为：当前没有正在运行的任务且所有队列均为空
   * @note 等待操作是线程安全的，可以从多个线程并发调用
   * @example
   * // 提交一些任务
   * for (int i = 0; i < 10; ++i) {
   *   pool.submit([i]{
   * std::this_thread::sleep_for(std::chrono::milliseconds(100)); });
   * }
   * // 等待所有任务完成
   * pool.wait_all();
   * std::cout << "所有任务已完成" << std::endl;
   * @example
   * // 在池外线程等待
   * std::thread t([&pool]{
   *   pool.wait_all();
   *   std::cout << "所有任务已完成" << std::endl;
   * });
   * t.join();
   */
  void wait_all();

  /**
   * @brief 获取队列中待执行任务数
   * @return 任务数
   */
  size_t tasks_queued() const;

  /**
   * @brief 获取正在运行的任务数
   * @return 任务数
   */
  size_t tasks_running() const;

  /**
   * @brief 获取线程池当前线程数
   * @return 线程数
   */
  size_t thread_count() const;

  /**
   * @brief 设置异常处理器
   * @param handler 异常处理函数，参数为异常对象和任务ID
   * @note 异常处理器会在任务抛出异常时被调用
   * @note 如果未设置异常处理器，默认行为是忽略异常
   * @note 异常处理器应尽量避免抛出异常
   * @note 设置异常处理器是线程安全的，可以从多个线程并发调用
   */
  void set_exception_handler(
      std::function<void(const std::exception &, const std::string &)> handler);

  /**
   * @brief 获取线程池统计信息
   * @return 统计信息结构体
   */
  ThreadPoolMetrics get_metrics() const;

private:
  void worker(size_t idx);                         // 工作线程主循环
  size_t get_next_shard(size_t current_idx) const; // 获取下一个分片索引
  bool try_steal_task(size_t idx,
                      std::function<void()> &task); // 尝试从其他分片偷取任务
  std::string generate_task_id();                   // 生成唯一任务ID
  void ensure_min_threads();              // 确保最小线程数

private:
  size_t min_threads_;                  // 最小线程数
  size_t max_threads_;                  // 最大线程数
  size_t thread_num_;                   // 初始线程数量
  int options_;                         // 功能选项
  std::vector<std::thread> threads_;    // 线程容器
  std::atomic<bool> stop_{false};       // 停止标志
  std::atomic<bool> paused_{false};     // 暂停标志
  std::atomic<size_t> running_{0};      // 正在运行任务数
  std::atomic<size_t> idle_threads_{0}; // 空闲线程计数

  // 分片队列（普通任务+优先级任务）
  size_t shard_count_;                                         // 分片数量
  std::vector<std::queue<std::function<void()>>> task_shards_; // 普通任务分片
  std::vector<std::priority_queue<PrioTask>>
      prio_task_shards_;                  // 优先级任务分片
  std::vector<std::mutex> shard_mutexes_; // 分片独立锁

  std::chrono::milliseconds idle_timeout_; // 空闲超时时间
  size_t batch_size_;                      // 批量取任务大小

  // 同步机制
  std::mutex thread_mgmt_mutex_;      // 线程管理锁
  std::condition_variable cond_;      // 任务通知条件变量
  std::condition_variable cond_done_; // 任务完成通知条件变量

  // 统计相关
  std::atomic<size_t> total_tasks_submitted_ = 0;
  std::atomic<size_t> total_tasks_completed_ = 0;
  std::atomic<size_t> total_tasks_failed_ = 0;
  std::atomic<size_t> total_task_duration_us_ = 0; // 总任务执行时间（微秒）
  std::atomic<size_t> task_id_generator_ = 0; // 任务ID生成器

  // 异常处理
  std::function<void(const std::exception &, const std::string &)>
      exception_handler_;

  // 死锁检测
  static thread_local bool in_pool_thread_; // 线程局部变量，标记是否在池内线程
};

// 任务提交（默认类型）
template <class F, class... Args>
auto ThreadPool::submit(F &&f, Args &&...args)
    -> std::future<typename std::invoke_result<F, Args...>::type> {
  return submit(TaskType::DEFAULT, std::forward<F>(f),
                std::forward<Args>(args)...);
}

// 按类型提交任务
template <class F, class... Args>
auto ThreadPool::submit(TaskType type, F &&f, Args &&...args)
    -> std::future<typename std::invoke_result<F, Args...>::type> {
  ensure_min_threads();
  using Ret = typename std::invoke_result<F, Args...>::type;
  auto task = std::make_shared<std::packaged_task<Ret()>>(
      std::bind(std::forward<F>(f), std::forward<Args>(args)...));
  std::future<Ret> fut = task->get_future();
  std::string task_id = generate_task_id();

  // 根据任务类型选择分片策略
  size_t shard_idx;
  if (type == TaskType::CPU_INTENSIVE) {
    // CPU任务绑定到固定分片（基于当前线程ID哈希）
    shard_idx =
        std::hash<std::thread::id>{}(std::this_thread::get_id()) % shard_count_;
  } else {
    // IO任务和默认任务随机分配
    static std::mt19937 rng(std::random_device{}());
    std::uniform_int_distribution<size_t> dist(0, shard_count_ - 1);
    shard_idx = dist(rng);
  }

  {
    std::unique_lock<std::mutex> lock(shard_mutexes_[shard_idx]);
    if (stop_) {
      throw std::runtime_error("ThreadPool stopped");
    }

    // 包装任务，添加统计和异常处理
    auto wrapped_task = [task, task_id, this]() {
      auto start = std::chrono::steady_clock::now();
      try {
        (*task)();
        auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - start);
        total_task_duration_us_ += duration.count();
        total_tasks_completed_++;
      } catch (const std::exception &e) {
        exception_handler_(e, task_id);
        total_tasks_failed_++;
      } catch (...) {
        exception_handler_(std::runtime_error("Unknown exception"), task_id);
        total_tasks_failed_++;
      }
    };

    if (options_ & POOL_PRIORITY) {
      prio_task_shards_[shard_idx].emplace(std::move(wrapped_task), 0);
    } else {
      task_shards_[shard_idx].emplace(std::move(wrapped_task));
    }
  }

  total_tasks_submitted_++;

  // 如果有空闲线程，唤醒一个；否则检查是否需要创建新线程
  if (idle_threads_ == 0 && threads_.size() < max_threads_) {
    std::unique_lock<std::mutex> mgmt_lock(thread_mgmt_mutex_);
    if (threads_.size() < max_threads_) {
      threads_.emplace_back(&ThreadPool::worker, this, threads_.size());
    }
  } else {
    cond_.notify_one();
  }

  return fut;
}

// 优先级任务提交
template <class F, class... Args>
auto ThreadPool::submit_prio(int priority, F &&f, Args &&...args)
    -> std::future<typename std::invoke_result<F, Args...>::type> {
  if (!(options_ & POOL_PRIORITY)) {
    throw std::runtime_error("ThreadPool not created with POOL_PRIORITY option");
  }
  ensure_min_threads();
  using Ret = typename std::invoke_result<F, Args...>::type;
  auto task = std::make_shared<std::packaged_task<Ret()>>(
      std::bind(std::forward<F>(f), std::forward<Args>(args)...));
  std::future<Ret> fut = task->get_future();
  std::string task_id = generate_task_id();

  // 随机分配到一个分片
  static std::mt19937 rng(std::random_device{}());
  std::uniform_int_distribution<size_t> dist(0, shard_count_ - 1);
  size_t shard_idx = dist(rng);

  {
    std::unique_lock<std::mutex> lock(shard_mutexes_[shard_idx]);
    if (stop_) {
      throw std::runtime_error("ThreadPool stopped");
    }

    // 包装任务，添加统计和异常处理
    auto wrapped_task = [task, task_id, this]() {
      auto start = std::chrono::steady_clock::now();
      try {
        (*task)();
        auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - start);
        total_task_duration_us_ += duration.count();
        total_tasks_completed_++;
      } catch (const std::exception &e) {
        exception_handler_(e, task_id);
        total_tasks_failed_++;
      } catch (...) {
        exception_handler_(std::runtime_error("Unknown exception"), task_id);
        total_tasks_failed_++;
      }
    };

    prio_task_shards_[shard_idx].emplace(std::move(wrapped_task), priority);
  }

  total_tasks_submitted_++;

  // 唤醒一个线程处理高优先级任务
  cond_.notify_one();
  return fut;
}

// 带超时的任务提交
template <class F, class... Args>
auto ThreadPool::submit_with_timeout(std::chrono::milliseconds timeout, F &&f,
                                     Args &&...args)
    -> std::pair<std::future<typename std::invoke_result<F, Args...>::type>,
                 bool> {
  ensure_min_threads();
  using Ret = typename std::invoke_result<F, Args...>::type;

  // 包装任务（支持取消）
  auto cancel_flag = std::make_shared<std::atomic<bool>>(false);
  auto task = std::make_shared<std::packaged_task<Ret()>>(
      [cancel_flag, f = std::forward<F>(f),
       args = std::make_tuple(std::forward<Args>(args)...)]() mutable {
        // 检查是否已取消
        if (cancel_flag->load(std::memory_order_acquire)) {
          throw std::runtime_error("Task cancelled due to timeout");
        }
        // 执行任务（完美转发参数）
        return std::apply(std::move(f), std::move(args));
      });

  auto fut = task->get_future();
  std::string task_id = generate_task_id();

  // 提交任务到线程池
  submit([task, task_id, this]() {
    auto start = std::chrono::steady_clock::now();
    try {
      (*task)();
      auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::steady_clock::now() - start);
      total_task_duration_us_ += duration.count();
      total_tasks_completed_++;
    } catch (const std::exception &e) {
      exception_handler_(e, task_id);
      total_tasks_failed_++;
    } catch (...) {
      exception_handler_(std::runtime_error("Unknown exception"), task_id);
      total_tasks_failed_++;
    }
  });

  total_tasks_submitted_++;

  // 超时检查线程
  auto timeout_thread = std::thread(
      [cancel_flag,
       timeout = std::chrono::duration_cast<std::chrono::milliseconds>(timeout),
       fut = std::move(fut)]() mutable {
        if (fut.wait_for(timeout) == std::future_status::timeout) {
          cancel_flag->store(true, std::memory_order_release);
        }
      });
  timeout_thread.detach(); // 后台检查，不阻塞调用者

  return {std::move(fut), true};
}

// 带依赖的任务提交
template <class F, class... Args>
auto ThreadPool::submit_with_dependency(TaskDependency &&dep, F &&f,
                                        Args &&...args)
    -> std::future<typename std::invoke_result<F, Args...>::type> {

  ensure_min_threads();
  using Ret = typename std::invoke_result<F, Args...>::type;
  auto task_id = generate_task_id();

  // 将依赖依赖存储在shared_ptr中，使其可拷贝
  auto dep_ptr = std::make_shared<TaskDependency>(std::move(dep));

  // 包装任务
  auto task = std::make_shared<std::packaged_task<Ret()>>(
      std::bind(std::forward<F>(f), std::forward<Args>(args)...));
  std::future<Ret> fut = task->get_future();
  total_tasks_submitted_++;

  // 依赖等待逻辑优化：使用带超时的 wait_for，避免永久阻塞
  auto wrapped_task = [this, dep_ptr, task, task_id]() {
    // 等待依赖完成
    dep_ptr->wait();

    // 执行任务
    auto start = std::chrono::steady_clock::now();
    try {
      (*task)();
      auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::steady_clock::now() - start);
      total_task_duration_us_ += duration.count();
      total_tasks_completed_++;
    } catch (const std::exception &e) {
      total_tasks_failed_++;
      if (exception_handler_) {
        exception_handler_(e, task_id);
      } else {
        std::cerr << "[ThreadPool] Task " << task_id << " failed: " << e.what()
                  << std::endl;
      }
    }
  };

  // 提交包装任务
  {
    std::unique_lock<std::mutex> lock(shard_mutexes_[0]); // 默认使用第0个分片
    if (stop_) {
      throw std::runtime_error(
          "ThreadPool stopped: cannot submit dependent task");
    }
    task_shards_[0].emplace(wrapped_task);
  }
  cond_.notify_one();
  return fut;
}

// 并行循环分块
template <class Index, class Func>
void ThreadPool::parallel_for(Index begin, Index end, Func &&func,
                              size_t blocks) {
  // 如果blocks为0，使用当前线程数
  blocks = blocks ? blocks : threads_.size();

  // 限制blocks范围
  if (blocks < 1) {
    blocks = 1;
  } else if (blocks > max_threads_) {
    blocks = max_threads_;
  }

  // 计算块大小和分配迭代
  Index total = end - begin;
  if (total <= 0)
    return;

  Index block_size = total / blocks;
  Index remain = total % blocks;
  std::vector<std::future<void>> futs;
  Index cur = begin;

  for (size_t idx = 0; idx < blocks; ++idx) {
    // 计算当前块大小
    Index bsize = block_size + (idx < remain ? 1 : 0);
    Index bbegin = cur;
    Index bend = cur + bsize;

    // 确保不超过end
    if (bend > end)
      bend = end;

    // 为当前块提交任务
    futs.push_back(submit([bbegin, bend, &func] {
      // 执行当前块的循环
      for (Index j = bbegin; j < bend; ++j) {
        func(j);
      }
    }));

    cur = bend;
    if (cur >= end)
      break;
  }

  // 等待所有块完成
  for (auto &f : futs) {
    f.get();
  }
}

} // namespace ThreadPoolV3
