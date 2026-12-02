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
    PRIVATE third_party/tomlplusplus)
target_link_libraries(exchange_simulator_core PUBLIC Threads::Threads)
if(MSVC)
    target_compile_options(exchange_simulator_core PRIVATE /W4 /permissive-)
else()
    target_compile_options(exchange_simulator_core PRIVATE -Wall -Wextra -Wpedantic)
endif()

include(CTest)
include(cmake/asio.cmake)

add_executable(exchange-simulator native/src/main.cpp native/src/http_server.cpp)
# 接入层是 asio 协程 + 单线程事件循环（IOCP 在后端复用所有连接的读写），
# HTTP 线程数固定为配置项 server.io_threads（默认 1），与并发连接数解耦：
# 连接数只影响内存，不再影响线程。撮合仍跑在自己的专用线程上（pipeline.cpp），
# 两条路径之间只有"结果就绪时一次 asio::post"，没有任何阻塞等待。
# 第三方库版本与许可证见 third_party/asio；asio 的编译定义/链接库收口在
# cmake/asio.cmake 的 asio_target 里（所有翻译单元必须完全一致）。
target_include_directories(exchange-simulator SYSTEM PRIVATE third_party/tomlplusplus)
target_link_libraries(exchange-simulator PRIVATE exchange_simulator_core asio_target
    ${CMAKE_DL_LIBS})

if(BUILD_TESTING)
    add_executable(exchange_simulator_core_tests native/tests/matching_core_test.cpp)
    target_link_libraries(exchange_simulator_core_tests PRIVATE exchange_simulator_core)
    if(MSVC)
        target_compile_options(exchange_simulator_core_tests PRIVATE /UNDEBUG)
    else()
        target_compile_options(exchange_simulator_core_tests PRIVATE -UNDEBUG)
    endif()
    add_test(NAME exchange_simulator_core_tests COMMAND exchange_simulator_core_tests)

    # 异步提交（事件循环接入层依赖的接口）：结果回调、超时、并发与停机语义
    add_executable(exchange_simulator_async_tests native/tests/pipeline_async_test.cpp)
    target_link_libraries(exchange_simulator_async_tests PRIVATE exchange_simulator_core)
    if(MSVC)
        target_compile_options(exchange_simulator_async_tests PRIVATE /UNDEBUG)
    else()
        target_compile_options(exchange_simulator_async_tests PRIVATE -UNDEBUG)
    endif()
    add_test(NAME exchange_simulator_async_tests COMMAND exchange_simulator_async_tests)

    # 事件循环接入层的协议行为（keep-alive / HEAD / chunked / 流水线 / 431 / 400 / 并发协程）
    add_executable(exchange_simulator_http_tests
        native/tests/http_server_test.cpp native/src/http_server.cpp)
    target_include_directories(exchange_simulator_http_tests PRIVATE native/include)
    target_link_libraries(exchange_simulator_http_tests PRIVATE asio_target)
    if(MSVC)
        target_compile_options(exchange_simulator_http_tests PRIVATE /UNDEBUG)
    else()
        target_compile_options(exchange_simulator_http_tests PRIVATE -UNDEBUG)
    endif()
    add_test(NAME exchange_simulator_http_tests COMMAND exchange_simulator_http_tests)
endif()

# 流水线微基准（不进 ctest，需手动运行：build/exchange_simulator_pipeline_bench）
add_executable(exchange_simulator_pipeline_bench native/tests/pipeline_bench.cpp)
target_link_libraries(exchange_simulator_pipeline_bench PRIVATE exchange_simulator_core)
if(NOT MSVC)
    target_compile_options(exchange_simulator_pipeline_bench PRIVATE -O2)
endif()

# 接入层压测客户端（不进 ctest，需手动运行：build/exchange_simulator_http_bench.exe --port 8080）
# 为什么不用 Python 的 benchmark_http.py：那个脚本的客户端自己就是天花板（约 3.5k 请求/秒），
# 量不出服务端余量。这里用同一套 asio 协程写负载发生器，单条 io 线程就能打满 2 万+。
add_executable(exchange_simulator_http_bench native/tests/http_bench.cpp)
target_link_libraries(exchange_simulator_http_bench PRIVATE asio_target)
if(NOT MSVC)
    target_compile_options(exchange_simulator_http_bench PRIVATE -O2)
endif()
