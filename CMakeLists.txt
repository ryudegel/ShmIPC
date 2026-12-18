cmake_minimum_required(VERSION 3.14)
project(shm_mpmc_ring LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(SHM_IPC_NO_BOOST "Force the native shared memory and queue implementations" OFF)
option(SHM_IPC_REQUIRE_BOOST "Require Boost headers instead of silently falling back" OFF)
option(SHM_IPC_WARNINGS_AS_ERRORS "Treat compiler warnings as errors in the test target" OFF)
if(SHM_IPC_NO_BOOST AND SHM_IPC_REQUIRE_BOOST)
    message(FATAL_ERROR "SHM_IPC_NO_BOOST and SHM_IPC_REQUIRE_BOOST are mutually exclusive")
endif()

find_package(Threads REQUIRED)

add_library(shm_mpmc_ring INTERFACE)
target_include_directories(shm_mpmc_ring INTERFACE
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
)
target_compile_features(shm_mpmc_ring INTERFACE cxx_std_17)
if(SHM_IPC_NO_BOOST)
    target_compile_definitions(shm_mpmc_ring INTERFACE SHM_IPC_NO_BOOST)
else()
    if(SHM_IPC_REQUIRE_BOOST)
        find_package(Boost REQUIRED)
        target_compile_definitions(shm_mpmc_ring INTERFACE SHM_IPC_REQUIRE_BOOST)
    else()
        find_package(Boost QUIET)
    endif()
    if(Boost_FOUND)
        target_include_directories(shm_mpmc_ring SYSTEM INTERFACE ${Boost_INCLUDE_DIRS})
    endif()
endif()

target_link_libraries(shm_mpmc_ring INTERFACE Threads::Threads)
if(WIN32)
    target_link_libraries(shm_mpmc_ring INTERFACE ws2_32)
else()
    target_link_libraries(shm_mpmc_ring INTERFACE rt)
endif()

add_executable(shm_ring_test test/shm_ring_test.cpp)
target_link_libraries(shm_ring_test PRIVATE shm_mpmc_ring)
if(MSVC)
    target_compile_options(shm_ring_test PRIVATE /utf-8 /W4)
    if(SHM_IPC_WARNINGS_AS_ERRORS)
        target_compile_options(shm_ring_test PRIVATE /WX)
    endif()
else()
    target_compile_options(shm_ring_test PRIVATE -Wall -Wextra)
    if(SHM_IPC_WARNINGS_AS_ERRORS)
        target_compile_options(shm_ring_test PRIVATE -Werror)
    endif()
endif()

include(CTest)
if(BUILD_TESTING)
    # Keep CI load modest: these are correctness smoke tests, not performance gates.
    add_test(NAME bench_direct COMMAND shm_ring_test --role bench --domain 177
        --subs 2 --sizes 128,1400,1900 --counts 200,500 --rate 2000)
    add_test(NAME bench_async COMMAND shm_ring_test --role bench --domain 178
        --subs 2 --sizes 1400 --counts 500 --rate 2000 --via-async-queue)
    add_test(NAME chaos_mpmc COMMAND shm_ring_test --role chaos --domain 179
        --pubs 3 --subs 5 --size 1400 --rate 500 --duration 6 --interval-ms 250)
    set_tests_properties(bench_direct bench_async chaos_mpmc
        PROPERTIES TIMEOUT 90 RUN_SERIAL TRUE)
endif()
