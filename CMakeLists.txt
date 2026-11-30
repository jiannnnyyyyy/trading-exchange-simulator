cmake_minimum_required(VERSION 3.20)
project(exchange_simulator LANGUAGES CXX)

find_package(Threads REQUIRED)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_library(exchange_simulator_core
    native/src/matching_core.cpp
    native/src/base_info.cpp
    native/src/protocol.cpp
    native/src/gateway.cpp
    native/src/pipeline.cpp
    native/src/runtime.cpp
    native/src/wal.cpp
)
target_include_directories(exchange_simulator_core PUBLIC native/include
    PRIVATE third_party/cpp-httplib third_party/tomlplusplus)
target_link_libraries(exchange_simulator_core PUBLIC Threads::Threads)
if(MSVC)
    target_compile_options(exchange_simulator_core PRIVATE /W4 /permissive-)
else()
    target_compile_options(exchange_simulator_core PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_executable(exchange-simulator native/src/main.cpp)
target_include_directories(exchange-simulator PRIVATE
    third_party/cpp-httplib third_party/tomlplusplus)
# cpp-httplib 的 worker 数默认是编译期常量 max(8, 核数-1)，handler 又是"一请求一线程"
# 同步阻塞等待撮合结果，因此连接数一旦超过 worker 数，请求就会排队到读超时——实测 24/32
# 并发时吞吐从 3.8k 掉到 440 左右，而 Rust 的 axum 单线程事件循环不会塌。这里把 worker
# 上限抬到与并发同量级，复现 Rust 的伸缩曲线。可用 -DEXCHANGE_SIM_THREAD_POOL_COUNT=NN 覆盖。
set(EXCHANGE_SIM_THREAD_POOL_COUNT 64 CACHE STRING "cpp-httplib HTTP worker threads")
target_compile_definitions(exchange-simulator PRIVATE
    CPPHTTPLIB_THREAD_POOL_COUNT=${EXCHANGE_SIM_THREAD_POOL_COUNT}
    # 关掉 Nagle：请求/响应都是小包，延迟敏感；实测能收敛 p99 尾部。
    CPPHTTPLIB_TCP_NODELAY=1)
target_link_libraries(exchange-simulator PRIVATE exchange_simulator_core ${CMAKE_DL_LIBS})
if(WIN32)
    target_link_libraries(exchange-simulator PRIVATE ws2_32)
endif()

include(CTest)
if(BUILD_TESTING)
    add_executable(exchange_simulator_core_tests native/tests/matching_core_test.cpp)
    target_link_libraries(exchange_simulator_core_tests PRIVATE exchange_simulator_core)
    if(MSVC)
        target_compile_options(exchange_simulator_core_tests PRIVATE /UNDEBUG)
    else()
        target_compile_options(exchange_simulator_core_tests PRIVATE -UNDEBUG)
    endif()
    add_test(NAME exchange_simulator_core_tests COMMAND exchange_simulator_core_tests)
endif()

# 流水线微基准（不进 ctest，需手动运行：build/exchange_simulator_pipeline_bench）
add_executable(exchange_simulator_pipeline_bench native/tests/pipeline_bench.cpp)
target_link_libraries(exchange_simulator_pipeline_bench PRIVATE exchange_simulator_core)
if(NOT MSVC)
    target_compile_options(exchange_simulator_pipeline_bench PRIVATE -O2)
endif()
