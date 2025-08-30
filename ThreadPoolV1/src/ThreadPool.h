#pragma once

#include <condition_variable>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <queue>
#include <stdexcept>
#include <thread>
#include <vector>

namespace ThreadPoolV1 {

/**
 * @brief 线程池类，支持任务异步提交和多线程并发执行
 */
class ThreadPool {
public:
  /**
   * @brief 构造线程池对象
   * @param threads 线程池中的线程数量
   */
  explicit ThreadPool(size_t threads);

  /**
   * @brief 向线程池提交一个任务
   * @tparam F    函数类型
   * @tparam Args 参数类型
   * @param f     任务函数
   * @param args  任务参数
   * @return std::future<typename std::invoke_result<F, Args...>::type>
   *         返回任务的future对象，可用于获取结果
   */
  template <class F, class... Args>
  auto enqueue(F &&f, Args &&...args)
      -> std::future<typename std::invoke_result<F, Args...>::type> {

    using return_type = typename std::invoke_result<F, Args...>::type;
    // 创建打包任务（带参数绑定）
    auto task = std::make_shared<std::packaged_task<return_type()>>(
        std::bind(std::forward<F>(f), std::forward<Args>(args)...));
    // 获取future对象
    std::future<return_type> res = task->get_future();
    {
      std::unique_lock<std::mutex> lock(queue_mutex_);
      // 如果线程池已停止则抛异常
      if (stop_) {
        throw std::runtime_error("enqueue on stopped ThreadPool");
      }
      // 将任务加入队列
      tasks_que_.emplace([task]() { (*task)(); });
    }
    // 通知一个工作线程有新任务
    condition_.notify_one();
    return res;
  }

  /**
   * @brief 析构线程池对象，安全关闭所有线程
   */
  virtual ~ThreadPool();

private:
  std::vector<std::thread> workers_vec_;        // 工作线程列表
  std::queue<std::function<void()>> tasks_que_; // 任务队列
  std::mutex queue_mutex_;                      // 任务队列互斥锁
  std::condition_variable condition_; // 条件变量用于任务通知
  bool stop_ = false;                 // 停止标志
};

} // namespace ThreadPoolV1