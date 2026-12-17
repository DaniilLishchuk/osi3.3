cmake_minimum_required(VERSION 3.10)
project(CACHE_PROXY C)
set(CMAKE_C_STANDARD 17)
set(CMAKE_C_STANDARD_REQUIRED ON)
find_package(Threads REQUIRED)
add_executable(CACHE_PROXY
    src/launcher.c
    src/service.c
    src/http_codec.c
    src/socket_io.c
    src/reply_store.c
    picohttpparser/picohttpparser.c
)
target_include_directories(CACHE_PROXY PRIVATE include picohttpparser)
target_compile_options(CACHE_PROXY PRIVATE -Wall -Wextra -Werror)
target_link_libraries(CACHE_PROXY PRIVATE Threads::Threads)
