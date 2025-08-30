
cmake_minimum_required(VERSION 3.12)
project(ThreadPoolMgrV1 LANGUAGES CXX)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(GTest REQUIRED)

add_library(ThreadPoolV1 src/ThreadPool.h src/ThreadPool.cpp)
add_executable(ThreadPoolV1Tests test/test.cpp)
target_link_libraries(ThreadPoolV1Tests PRIVATE ThreadPoolV1 GTest::GTest GTest::Main)

enable_testing()
add_test(NAME ThreadPoolV1Tests COMMAND ThreadPoolV1Tests)

add_executable(ThreadPoolV1Example example/example.cpp)
target_link_libraries(ThreadPoolV1Example PRIVATE ThreadPoolV1)