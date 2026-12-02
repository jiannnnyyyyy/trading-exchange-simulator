# asio 依赖的唯一来源（布局参考 CppServer 的 modules/asio.cmake）。
#
# 为什么要有这个目标：asio 要求**所有翻译单元的编译配置完全一致**
# （ASIO_STANDALONE、_WIN32_WINNT、是否 ASIO_SEPARATE_COMPILATION）。
# 以前这些定义散落在 exe 目标、HTTP 测试目标和我们手写的构建脚本三处，
# 任何一处漏写就是 ODR 不一致（症状是极其难查的运行期怪问题）。
# 现在只有这里写一次，谁用谁链接 asio_target。
#
# 关于 ASIO_SEPARATE_COMPILATION（CppServer 用了这个开关，我们**不用**）：
# 它把 asio 的实现文件单独编译一次，但协程（awaitable）与各服务的模板实例化
# 仍然留在使用方 TU 里。本机 gcc 16 / -O3 实测：main.cpp 从 25.8 s 变成 28.1 s，
# 外加一次实现文件编译 16.8 s，是净亏。所以这里只把 include/定义/链接收口。

if(NOT TARGET asio_target)
    add_library(asio_target INTERFACE)

    # third_party 头按 SYSTEM 引入：既不产生第三方告警，也让 -Wall -Wextra 保持干净
    target_include_directories(asio_target SYSTEM INTERFACE
        "${CMAKE_CURRENT_SOURCE_DIR}/third_party/asio/include")

    target_compile_definitions(asio_target INTERFACE
        ASIO_STANDALONE
        _WIN32_WINNT=0x0A00)   # IOCP + ConnectEx/AcceptEx 需要的最低版本

    if(WIN32)
        # AcceptEx/GetAcceptExSockaddrs 在 mswsock，其余在 ws2_32
        target_link_libraries(asio_target INTERFACE ws2_32 mswsock)
    endif()
endif()
