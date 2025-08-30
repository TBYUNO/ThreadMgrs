#include "../src/ThreadPool.h"
#include <iostream>
#include <string>

using namespace ThreadPoolV2;

void printUsage(const char *prog) {
  std::cout << "==============================================================="
            << std::endl;
  std::cout << "用法: " << prog << " [线程池数] [线程数] " << std::endl;
  std::cout << "例如: " << prog << " 2 5" << std::endl;
  std::cout << "如果不输入参数，则使用默认值。" << std::endl;
  std::cout << "==============================================================="
            << std::endl;
}

int main(int argc, char *argv[]) {
  printUsage(argv[0]);
  size_t threads = 2;
  size_t tasks = 5;
  if (argc > 1) {
    threads = std::stoull(argv[1]);
  }
  if (argc > 2) {
    tasks = std::stoull(argv[2]);
  }

  std::cout << "==============================================================="
            << std::endl;
  std::cout << "线程池实例演示，线程数: " << threads << "，任务数: " << tasks
            << std::endl;

  ThreadPool pool(threads);

  std::vector<std::future<std::string>> results;
  for (size_t idx = 0; idx < tasks; ++idx) {
    results.push_back(pool.submit(
        [](size_t idx) {
          return std::string("任务 ") + std::to_string(idx) + " 完成";
        },
        idx));
  }
  for (auto &fut : results) {
    std::cout << fut.get() << std::endl;
  }

  std::cout << "线程池实例演示结束。" << std::endl;
  std::cout << "==============================================================="
            << std::endl;
  return 0;
}