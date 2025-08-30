cmake_minimum_required(VERSION 3.10)
project(ThreadPoolV3)

# 编译配置
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -pthread -Wall -Wextra -Werror -g")  # 启用线程支持、警告和调试信息

# 包含头文件目录
include_directories(src)

# 示例程序
add_executable(example 
    example/example.cpp 
    src/ThreadPool.cpp
)
target_link_libraries(example pthread)

# 测试程序
find_package(GTest REQUIRED)
include_directories(${GTEST_INCLUDE_DIRS})
add_executable(test_thread_pool 
    test/test.cpp 
    src/ThreadPool.cpp
)
target_link_libraries(test_thread_pool 
    GTest::gtest 
    GTest::gtest_main 
    pthread
)

# 支持测试命令
enable_testing()
add_test(NAME ThreadPoolTests COMMAND test_thread_pool)