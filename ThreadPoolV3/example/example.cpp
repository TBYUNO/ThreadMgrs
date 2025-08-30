#include <iostream>
#include <vector>
#include <string>
#include <chrono>
#include <thread>
#include <numeric>
#include <iomanip>
#include <cstdlib>  // 用于 atoi/atol 解析命令行参数
#include <stdexcept>
#include "../src/ThreadPool.h"

// -------------------------- 工具函数：参数解析与格式化输出 --------------------------
// 辅助函数：打印线程池统计信息
void print_pool_metrics(const ThreadPoolV3::ThreadPool& pool, const std::string& stage) {
    auto metrics = pool.get_metrics();
    std::cout << "\n==================================== " << stage << " ====================================\n";
    std::cout << "总提交任务数: " << metrics.total_tasks_submitted << "\n";
    std::cout << "总完成任务数: " << metrics.total_tasks_completed << "\n";
    std::cout << "总失败任务数: " << metrics.total_tasks_failed << "\n";
    std::cout << "当前排队任务: " << metrics.current_queued_tasks << "\n";
    std::cout << "当前运行任务: " << metrics.current_running_tasks << "\n";
    std::cout << "当前线程数  : " << metrics.current_thread_count << "\n";
    std::cout << "平均任务耗时: " << metrics.avg_task_duration.count() << " ms\n";
    std::cout << "=====================================================================================\n";
}

// 辅助函数：打印使用说明（当用户输入参数错误时）
void print_usage(const char* program_name) {
    std::cout << "ThreadPoolV3 功能演示 - 支持自定义线程池参数\n";
    std::cout << "使用方式：" << program_name << " [可选参数]\n";
    std::cout << "可选参数说明：\n";
    std::cout << "  --min-threads N    最小线程数（默认：根据CPU核心数自动计算，通常为 CPU核心数/2）\n";
    std::cout << "  --max-threads N    最大线程数（默认：根据CPU核心数自动计算，通常为 CPU核心数）\n";
    std::cout << "  --idle-timeout MS  空闲线程超时时间（单位：毫秒，默认：3000ms）\n";
    std::cout << "  --batch-size N     批量取任务大小（默认：3）\n";
    std::cout << "  --help             显示此帮助信息\n";
    std::cout << "\n示例：\n";
    std::cout << "  " << program_name << " --min-threads 2 --max-threads 8 --idle-timeout 5000\n";
    std::cout << "  " << program_name << " --batch-size 5 （仅自定义批量取任务大小，其他用默认）\n";
}

// 辅助函数：解析命令行参数（返回解析后的参数，未输入则为默认值）
struct PoolParams {
    size_t min_threads = 0;                  // 0 表示使用线程池内部默认逻辑
    size_t max_threads = 0;                  // 0 表示使用线程池内部默认逻辑
    std::chrono::milliseconds idle_timeout = std::chrono::milliseconds(3000);
    size_t batch_size = 3;
};

PoolParams parse_command_line_args(int argc, char* argv[]) {
    PoolParams params;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        // 解析 --min-threads
        if (arg == "--min-threads" && i + 1 < argc) {
            int val = atoi(argv[++i]);
            if (val < 0) throw std::invalid_argument("最小线程数不能为负数");
            params.min_threads = static_cast<size_t>(val);
        }
        // 解析 --max-threads
        else if (arg == "--max-threads" && i + 1 < argc) {
            int val = atoi(argv[++i]);
            if (val < 1) throw std::invalid_argument("最大线程数至少为1");
            params.max_threads = static_cast<size_t>(val);
        }
        // 解析 --idle-timeout
        else if (arg == "--idle-timeout" && i + 1 < argc) {
            long val = atol(argv[++i]);
            if (val < 100) throw std::invalid_argument("空闲超时时间至少为100ms");
            params.idle_timeout = std::chrono::milliseconds(val);
        }
        // 解析 --batch-size
        else if (arg == "--batch-size" && i + 1 < argc) {
            int val = atoi(argv[++i]);
            if (val < 1) throw std::invalid_argument("批量取任务大小至少为1");
            params.batch_size = static_cast<size_t>(val);
        }
        // 解析 --help
        else if (arg == "--help") {
            print_usage(argv[0]);
            exit(0); // 显示帮助后退出
        }
        // 未知参数
        else {
            throw std::invalid_argument("未知参数：" + arg + "（使用 --help 查看帮助）");
        }
    }

    // 校验：若用户同时输入了 min 和 max，确保 min <= max
    if (params.min_threads != 0 && params.max_threads != 0 && params.min_threads > params.max_threads) {
        throw std::invalid_argument("最小线程数不能大于最大线程数");
    }

    return params;
}

// 辅助函数：打印最终生效的线程池参数
void print_effective_params(const PoolParams& input_params, const ThreadPoolV3::ThreadPool& pool) {
    // 获取线程池实际生效的线程数（因 input_params 可能为0，需从 pool 统计中获取）
    size_t effective_min = (input_params.min_threads != 0) ? input_params.min_threads : pool.thread_count();
    size_t effective_max = (input_params.max_threads != 0) ? input_params.max_threads : pool.thread_count();

    std::cout << "\n==================================== 线程池最终参数 ====================================\n";
    std::cout << "最小线程数        : " << effective_min << "（" 
              << (input_params.min_threads != 0 ? "用户输入" : "自动计算") << "）\n";
    std::cout << "最大线程数        : " << effective_max << "（" 
              << (input_params.max_threads != 0 ? "用户输入" : "自动计算") << "）\n";
    std::cout << "空闲线程超时时间  : " << input_params.idle_timeout.count() << "ms（" 
              << (input_params.idle_timeout.count() != 3000 ? "用户输入" : "默认") << "）\n";
    std::cout << "批量取任务大小    : " << input_params.batch_size << "（" 
              << (input_params.batch_size != 3 ? "用户输入" : "默认") << "）\n";
    std::cout << "启用功能          : 优先级任务 + 暂停恢复 + 死锁检测\n";
    std::cout << "=====================================================================================\n";
}

// -------------------------- 核心功能测试函数 --------------------------
void test_basic_tasks(ThreadPoolV3::ThreadPool& pool) {
    std::cout << "\n【测试1：普通任务提交】\n";

    // 无参数无返回值任务
    pool.submit([]() {
        std::cout << "[普通任务1] 无参数无返回值任务执行（线程ID: " << std::this_thread::get_id() << "）\n";
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    });

    // 带参数任务
    pool.submit([](const std::string& msg, int num) {
        std::cout << "[普通任务2] 带参数任务：" << msg << "，数值: " << num 
                  << "（线程ID: " << std::this_thread::get_id() << "）\n";
    }, "Hello ThreadPool", 2024);

    // 有返回值任务
    auto fut_add = pool.submit([](int a, int b) -> int {
        std::this_thread::sleep_for(std::chrono::milliseconds(150));
        return a + b;
    }, 10, 20);

    // 批量提交任务
    std::vector<std::future<int>> futs_square;
    for (int i = 1; i <= 5; ++i) {
        futs_square.push_back(pool.submit([i]() -> int {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
            return i * i;
        }));
    }

    // 打印结果
    std::cout << "[普通任务3] 10 + 20 = " << fut_add.get() << "\n";
    std::cout << "[普通任务4] 1-5的平方结果：";
    for (auto& fut : futs_square) {
        std::cout << fut.get() << " ";
    }
    std::cout << "\n";

    pool.wait_all();
    print_pool_metrics(pool, "普通任务完成后统计");
}

void test_task_types(ThreadPoolV3::ThreadPool& pool) {
    std::cout << "\n【测试2：任务类型指定（CPU密集型/IO密集型）】\n";

    // CPU密集型任务（绑定固定分片）
    auto fut_cpu = pool.submit(ThreadPoolV3::TaskType::CPU_INTENSIVE, []() -> uint64_t {
        std::cout << "[CPU密集型任务] 计算1-1e6的和（线程ID: " << std::this_thread::get_id() << "）\n";
        uint64_t sum = 0;
        for (uint64_t i = 1; i <= 1'000'000; ++i) {
            sum += i;
        }
        return sum;
    });

    // IO密集型任务（随机分片）
    std::vector<std::future<void>> futs_io;
    for (int i = 1; i <= 3; ++i) {
        futs_io.push_back(pool.submit(ThreadPoolV3::TaskType::IO_INTENSIVE, [i]() {
            std::cout << "[IO密集型任务" << i << "] 模拟网络请求（线程ID: " << std::this_thread::get_id() << "）\n";
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
            std::cout << "[IO密集型任务" << i << "] 网络请求完成\n";
        }));
    }

    // 打印结果
    std::cout << "[CPU密集型任务] 1-1e6的和 = " << fut_cpu.get() << "\n";
    for (auto& fut : futs_io) {
        fut.get();
    }

    print_pool_metrics(pool, "任务类型测试完成后统计");
}

void test_priority_tasks(ThreadPoolV3::ThreadPool& pool) {
    std::cout << "\n【测试3：优先级任务（数值越大优先级越高）】\n";

    // 打乱提交顺序，验证优先级
    pool.submit_prio(-5, []() { // 低优先级
        std::cout << "[低优先级任务] 执行（优先级-5）\n";
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    });
    pool.submit_prio(10, []() { // 高优先级
        std::cout << "[高优先级任务] 执行（优先级10）\n";
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    });
    pool.submit_prio(0, []() { // 中优先级
        std::cout << "[中优先级任务] 执行（优先级0）\n";
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    });

    pool.wait_all();
    std::cout << "[优先级测试] 预期执行顺序：高优先级 → 中优先级 → 低优先级\n";
    print_pool_metrics(pool, "优先级任务完成后统计");
}

void test_dependent_tasks(ThreadPoolV3::ThreadPool& pool) {
    std::cout << "\n【测试4：带依赖的任务（任务B依赖任务A）】\n";

    // 依赖任务A（生成数据）
    auto fut_dep = pool.submit([]() -> std::vector<int> {
        std::cout << "[依赖任务A] 生成1-5数组（线程ID: " << std::this_thread::get_id() << "）\n";
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        return {1, 2, 3, 4, 5};
    });

    // 创建依赖关系
    ThreadPoolV3::TaskDependency dep;
    dep.add_dependency(fut_dep);

    // 依赖任务B（处理A的结果）
    auto fut_main = pool.submit_with_dependency(std::move(dep), [&fut_dep]() -> int {
        auto data = fut_dep.get();
        std::cout << "[依赖任务B] 数组求和（线程ID: " << std::this_thread::get_id() << "）\n";
        return std::accumulate(data.begin(), data.end(), 0);
    });

    // 打印结果
    std::cout << "[依赖任务B] 1-5的和 = " << fut_main.get() << "\n";
    print_pool_metrics(pool, "依赖任务完成后统计");
}

void test_timeout_tasks(ThreadPoolV3::ThreadPool& pool) {
    std::cout << "\n【测试5：带超时的任务（超时100ms未执行则取消）】\n";

    // 先提交繁忙任务，占满线程
    std::vector<std::future<void>> busy_futs;
    for (int i = 1; i <= 4; ++i) {
        busy_futs.push_back(pool.submit([i]() {
            std::cout << "[繁忙任务" << i << "] 占用线程300ms\n";
            std::this_thread::sleep_for(std::chrono::milliseconds(300));
        }));
    }

    // 提交超时任务
    auto [fut_timeout, submitted] = pool.submit_with_timeout(
        std::chrono::milliseconds(100),
        []() -> std::string {
            std::cout << "[超时任务] 成功执行（未超时）\n";
            return "任务完成";
        }
    );

    if (submitted) {
        try {
            auto result = fut_timeout.get();
            std::cout << "[超时任务] 结果：" << result << "\n";
        } catch (const std::exception& e) {
            std::cout << "[超时任务] 预期异常：" << e.what() << "\n";
        }
    }

    // 等待繁忙任务完成
    for (auto& fut : busy_futs) {
        fut.get();
    }

    print_pool_metrics(pool, "超时任务测试完成后统计");
}

void test_parallel_for(ThreadPoolV3::ThreadPool& pool) {
    std::cout << "\n【测试6：并行分块循环（1000元素数组并行翻倍）】\n";

    const size_t arr_size = 1000;
    std::vector<int> large_arr(arr_size, 1);
    std::mutex arr_mutex;

    // 并行分块处理
    pool.parallel_for(
        size_t(0),
        arr_size,
        [&large_arr, &arr_mutex](size_t idx) {
            int old_val = large_arr[idx];
            large_arr[idx] *= 2;
            if (idx % 100 == 0) {
                std::lock_guard<std::mutex> lock(arr_mutex);
                std::cout << "[并行循环] 索引" << idx << "：" << old_val << "→" << large_arr[idx] 
                          << "（线程ID: " << std::this_thread::get_id() << "）\n";
            }
        },
        4 // 分4块
    );

    // 验证结果
    std::cout << "[并行循环] 前10个元素验证：";
    for (int i = 0; i < 10; ++i) {
        std::cout << large_arr[i] << " ";
    }
    std::cout << "\n（预期所有元素为2）\n";

    print_pool_metrics(pool, "并行分块循环完成后统计");
}

void test_pause_resume(ThreadPoolV3::ThreadPool& pool) {
    std::cout << "\n【测试7：线程池暂停与恢复】\n";

    // 正常任务
    pool.submit([]() {
        std::cout << "[暂停测试-任务1] 正常执行（线程ID: " << std::this_thread::get_id() << "）\n";
        std::this_thread::sleep_for(std::chrono::milliseconds(150));
    });

    // 暂停线程池
    std::cout << "[暂停测试] 暂停线程池（新任务会排队，不执行）\n";
    pool.pause();

    // 提交暂停期间的任务（会排队，不执行）
    auto fut_paused = pool.submit([]() -> std::string {
        std::cout << "[暂停测试-任务2] 恢复后执行（线程ID: " << std::this_thread::get_id() << "）\n";
        return "任务2完成";
    });

    // 等待1秒，确认暂停期间任务不执行
    std::this_thread::sleep_for(std::chrono::seconds(1));
    std::cout << "[暂停测试] 暂停期间排队任务数：" << pool.tasks_queued() << "（预期1）\n";

    // 恢复线程池
    std::cout << "[暂停测试] 恢复线程池（排队任务开始执行）\n";
    pool.resume();

    // 等待恢复后的任务完成
    std::cout << "[暂停测试-任务2] 结果：" << fut_paused.get() << "\n";

    pool.wait_all();
    print_pool_metrics(pool, "暂停恢复测试完成后统计");
}

void test_exception_handler(ThreadPoolV3::ThreadPool& pool) {
    std::cout << "\n【测试8：自定义异常处理器】\n";

    // 设置自定义异常处理器（捕获任务抛出的异常）
    pool.set_exception_handler([](const std::exception& e, const std::string& task_id) {
        std::cerr << "[自定义异常处理器] 任务" << task_id << "抛出异常：" << e.what() << "\n";
    });

    // 提交一个会抛出异常的任务
    pool.submit([]() {
        std::cout << "[异常测试-任务1] 执行中（线程ID: " << std::this_thread::get_id() << "）\n";
        throw std::runtime_error("模拟任务逻辑错误（如空指针、数组越界）");
    });

    pool.wait_all();
    print_pool_metrics(pool, "异常处理测试完成后统计");
}

int main(int argc, char* argv[]) {
    try {
        std::cout << "==================================== ThreadPoolV3 功能演示 ====================================\n";
        
        // 解析命令行参数
        PoolParams params = parse_command_line_args(argc, argv);

        // 创建线程池（启用 POOL_PRIORITY + POOL_PAUSE + POOL_DEADLOCK_CHECK 功能）
        ThreadPoolV3::ThreadPool pool(
            params.min_threads,
            params.max_threads,
            ThreadPoolV3::POOL_PRIORITY | 
            ThreadPoolV3::POOL_PAUSE | 
            ThreadPoolV3::POOL_DEADLOCK_CHECK,
            params.idle_timeout,
            params.batch_size
        );

        // 打印最终生效的参数
        print_effective_params(params, pool);

        // 逐个执行测试（按功能复杂度递增）
        test_basic_tasks(pool);       // 1. 普通任务
        test_task_types(pool);        // 2. 任务类型
        test_priority_tasks(pool);    // 3. 优先级任务
        test_dependent_tasks(pool);   // 4. 依赖任务
        test_timeout_tasks(pool);     // 5. 超时任务
        test_parallel_for(pool);      // 6. 并行分块
        test_pause_resume(pool);      // 7. 暂停恢复
        test_exception_handler(pool); // 8. 异常处理

        std::cout << "\n==================================== 所有测试完成 ====================================\n";
        std::cout << "线程池功能验证完毕，所有测试场景均已覆盖\n";

    } catch (const std::exception& e) {
        std::cerr << "\n错误：" << e.what() << "\n";
        print_usage(argv[0]);
        return 1;
    }

    return 0;
}
