cmake_minimum_required(VERSION 3.16)
project(crash_resilient_queue LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)

add_library(drq
    src/crc32.cpp
    src/record.cpp
    src/wal_file.cpp
    src/durable_queue.cpp
)
target_include_directories(drq PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
if(MSVC)
    target_compile_options(drq PRIVATE /W4 /permissive-)
else()
    target_compile_options(drq PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_executable(drq_tests tests/test_durable_queue.cpp)
target_link_libraries(drq_tests PRIVATE drq Threads::Threads)

add_executable(dq_bench tools/dq_bench.cpp)
target_link_libraries(dq_bench PRIVATE drq)

add_executable(dq_cli tools/dq_cli.cpp)
target_link_libraries(dq_cli PRIVATE drq)

enable_testing()
add_test(NAME drq_tests COMMAND drq_tests)
