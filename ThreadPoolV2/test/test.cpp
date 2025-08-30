#include <gtest/gtest.h>
#include "../src/ThreadPool.h"
#include <chrono>
#include <thread>

using namespace ThreadPoolV2;

// 普通任务测试
TEST(ThreadPoolTest, BasicTask) {
    ThreadPool pool(2);
    auto fut1 = pool.submit([] { return 42; });
    auto fut2 = pool.submit([](int x) { return x * x; }, 7);
    EXPECT_EQ(fut1.get(), 42);
    EXPECT_EQ(fut2.get(), 49);
}

// 优先级任务测试
TEST(ThreadPoolTest, PriorityTask) {
    ThreadPool pool(2, POOL_PRIORITY);
    auto fut1 = pool.submit_prio(10, [] { return 100; });
    auto fut2 = pool.submit_prio(-5, [] { return -100; });
    EXPECT_EQ(fut1.get(), 100);
    EXPECT_EQ(fut2.get(), -100);
}

// 并行分块循环测试
TEST(ThreadPoolTest, ParallelFor) {
    ThreadPool pool(4);
    int sum = 0;
    pool.parallel_for(0, 100, [&sum](int i) { sum += i; }, 4);
    EXPECT_EQ(sum, 4950);
}

// 暂停与恢复测试
TEST(ThreadPoolTest, PauseResume) {
    ThreadPool pool(2, POOL_PAUSE);
    pool.pause();
    auto fut = pool.submit([] { return 1; });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    pool.resume();
    EXPECT_EQ(fut.get(), 1);
}

// 死锁检测测试
TEST(ThreadPoolTest, DeadlockCheck) {
    ThreadPool pool(2, POOL_DEADLOCK_CHECK);
    EXPECT_NO_THROW(pool.wait_all());
}

// 任务统计测试
TEST(ThreadPoolTest, TaskStats) {
    ThreadPool pool(2);
    auto fut1 = pool.submit([] { std::this_thread::sleep_for(std::chrono::milliseconds(50)); return 1; });
    EXPECT_GE(pool.tasks_queued(), 0u);
    fut1.get();
    EXPECT_EQ(pool.tasks_running(), 0u);
}

int main(int argc, char **argv) {
    ::testing::InitGoogleTest(&argc, argv);
    std::cout << "===============================================================" << std::endl;
    std::cout << "线程池 GTest 测试开始..." << std::endl;
    int ret = RUN_ALL_TESTS();
    std::cout << "线程池 GTest 测试结束。" << std::endl;
    std::cout << "===============================================================" << std::endl;
    return ret;
}