cmake_minimum_required(VERSION 3.10)
project(ThreadPoolV2)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

include_directories(src)

add_executable(example example/example.cpp src/ThreadPool.cpp)
add_executable(test_thread_pool test/test.cpp src/ThreadPool.cpp)

# gtest支持
find_package(GTest REQUIRED)
include_directories(${GTEST_INCLUDE_DIRS})
target_link_libraries(test_thread_pool GTest::gtest GTest::gtest_main pthread)
target_link_libraries(example pthread)