#include "ThreadPool.h"

namespace ThreadPoolV1 {

ThreadPool::ThreadPool(size_t threads) : stop_(false) {
  // 启动指定数量的工作线程
  for (size_t idx = 0; idx < threads; ++idx) {
    workers_vec_.emplace_back([this] {
      // 工作线程循环处理任务
      for (;;) {
        std::function<void()> task;
        {
          // 加锁访问任务队列
          std::unique_lock<std::mutex> lock(this->queue_mutex_);
          // 等待有任务或线程池停止
          this->condition_.wait(lock, [this] {
            return this->stop_ || !this->tasks_que_.empty();
          });
          // 如果线程池停止且没有任务，则退出线程
          if (this->stop_ && this->tasks_que_.empty()) {
            return;
          }
          // 取出一个任务
          task = std::move(this->tasks_que_.front());
          this->tasks_que_.pop();
        }
        // 执行任务
        task();
      }
    });
  }
}

// 析构函数，关闭线程池
ThreadPool::~ThreadPool() {
  {
    std::unique_lock<std::mutex> lock(queue_mutex_);
    stop_ = true; // 设置停止标志
  }
  condition_.notify_all(); // 唤醒所有线程
  for (std::thread &worker : workers_vec_) {
    if (worker.joinable()) {
      worker.join(); // 等待线程结束
    }
  }
}

} // namespace ThreadPoolV1