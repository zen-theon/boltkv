cmake_minimum_required(VERSION 3.16)
project(boltkv LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(Threads REQUIRED)

add_executable(boltkv_cli src/main.cpp)
target_link_libraries(boltkv_cli PRIVATE Threads::Threads)

add_executable(boltkv_bench src/benchmark.cpp)
target_link_libraries(boltkv_bench PRIVATE Threads::Threads)

if(MSVC)
    target_compile_options(boltkv_cli PRIVATE /O2 /W4)
    target_compile_options(boltkv_bench PRIVATE /O2 /W4)
else()
    target_compile_options(boltkv_cli PRIVATE -O3 -Wall -Wextra)
    target_compile_options(boltkv_bench PRIVATE -O3 -Wall -Wextra)
endif()