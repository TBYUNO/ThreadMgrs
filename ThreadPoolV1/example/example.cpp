#include "../src/ThreadPool.h"

#include <chrono>
#include <iostream>

size_t g_threads = 4;
size_t g_rounds = 8;

void printUsage(const char *prog) {
  std::cout << "==============================================================="
            << std::endl;
  std::cout << "用法: " << prog << " [线程池数] [线程数] " << std::endl;
  std::cout << "例如: " << prog << " 4 8" << std::endl;
  std::cout << "如果不输入参数，则使用默认值。" << std::endl;
  std::cout << "==============================================================="
            << std::endl;
}

int main(int argc, char *argv[]) {
  printUsage(argv[0]);
  if (argc > 1)
    g_threads = std::stoull(argv[1]);
  if (argc > 2)
    g_rounds = std::stoull(argv[2]);

  std::cout << "==============================================================="
            << std::endl;
  std::cout << "测试开始。" << std::endl;
  std::cout << "==============================================================="
            << std::endl;

  ThreadPoolV1::ThreadPool pool(g_threads);
  std::vector<std::future<int>> results;

  for (int idx = 0; idx < g_rounds; ++idx) {
    results.emplace_back(pool.enqueue([idx] {
      std::cout << "Task " << idx << " started. " << std::endl;
      std::this_thread::sleep_for(std::chrono::seconds(1));
      return idx * idx;
    }));
  }

  for (auto &&result : results) {
    std::cout << "Result: " << result.get() << std::endl;
  }

  std::cout << "All tasks completed." << std::endl;

  std::cout << "==============================================================="
            << std::endl;
  std::cout << "测试完成。" << std::endl;
  std::cout << "==============================================================="
            << std::endl;

  return 0;
}