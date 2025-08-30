
#include "../src/ThreadPool.h"

#include <atomic>
#include <chrono>
#include <gtest/gtest.h>

namespace ThreadPoolV1Test {
class ThreadPoolTest : public ::testing::Test {
protected:
  void SetUp() override {
    pool = std::make_unique<ThreadPoolV1::ThreadPool>(4);
  }
  void TearDown() override { pool.reset(); }
  std::unique_ptr<ThreadPoolV1::ThreadPool> pool;
  std::atomic<int> counter{0};
};

TEST_F(ThreadPoolTest, BasicFunctionality) {
  auto future = pool->enqueue([] { return 42; });
  EXPECT_EQ(future.get(), 42);
}

TEST_F(ThreadPoolTest, ConcurrentIncrement) {
  constexpr int tasks = 1000;
  std::vector<std::future<void>> futures;
  for (int i = 0; i < tasks; ++i) {
    futures.emplace_back(pool->enqueue([this] { counter++; }));
  }
  for (auto &fut : futures)
    fut.wait();
  EXPECT_EQ(counter, tasks);
}

TEST_F(ThreadPoolTest, ExceptionPropagation) {
  auto future = pool->enqueue([] {
    throw std::runtime_error("Test exception");
    return 0;
  });
  EXPECT_THROW(future.get(), std::runtime_error);
}

} // namespace ThreadPoolV1Test
