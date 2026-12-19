cmake_minimum_required(VERSION 3.14)
project(ShmIPC LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(SHM_IPC_DISABLE_BOOST "Disable Boost auto-detection and use OS native fallback" OFF)
option(SHM_IPC_STRICT_WARNINGS "Treat compiler warnings as errors" ON)

find_package(Threads REQUIRED)
if(NOT SHM_IPC_DISABLE_BOOST)
    find_package(Boost QUIET)
endif()

add_library(shm_ipc INTERFACE)
target_include_directories(shm_ipc INTERFACE
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
)
# MSVC requires /EHsc for C++ exception unwind semantics (no impact on GCC/Clang)
target_compile_options(shm_ipc INTERFACE
    $<$<CXX_COMPILER_ID:MSVC>:/EHsc>
)

if(SHM_IPC_DISABLE_BOOST)
    target_compile_definitions(shm_ipc INTERFACE SHM_IPC_NO_BOOST)
elseif(Boost_FOUND)
    target_include_directories(shm_ipc INTERFACE ${Boost_INCLUDE_DIRS})
endif()

add_executable(shm_ring_test test/shm_ring_test.cpp)
target_link_libraries(shm_ring_test PRIVATE shm_ipc)

if(SHM_IPC_STRICT_WARNINGS)
    target_compile_options(shm_ring_test PRIVATE
        $<$<CXX_COMPILER_ID:MSVC>:/W4 /WX>
        $<$<NOT:$<CXX_COMPILER_ID:MSVC>>:-Wall -Wextra -Werror>
    )
endif()

if(WIN32)
    target_link_libraries(shm_ring_test PRIVATE ws2_32 psapi winmm)
else()
    target_link_libraries(shm_ring_test PRIVATE Threads::Threads rt)
endif()
add_executable(shm4_phase1a_test test/shm4_phase1a_test.cpp)
target_link_libraries(shm4_phase1a_test PRIVATE shm_ipc)

if(SHM_IPC_STRICT_WARNINGS)
    target_compile_options(shm4_phase1a_test PRIVATE
        $<$<CXX_COMPILER_ID:MSVC>:/W4 /WX>
        $<$<NOT:$<CXX_COMPILER_ID:MSVC>>:-Wall -Wextra -Werror>
    )
endif()

if(WIN32)
    target_link_libraries(shm4_phase1a_test PRIVATE ws2_32 psapi winmm)
else()
    target_link_libraries(shm4_phase1a_test PRIVATE Threads::Threads rt)
endif()
add_executable(shm4_phase1b_test test/shm4_phase1b_test.cpp)
target_link_libraries(shm4_phase1b_test PRIVATE shm_ipc)

if(SHM_IPC_STRICT_WARNINGS)
    target_compile_options(shm4_phase1b_test PRIVATE
        $<$<CXX_COMPILER_ID:MSVC>:/W4 /WX>
        $<$<NOT:$<CXX_COMPILER_ID:MSVC>>:-Wall -Wextra -Werror>
    )
endif()

if(WIN32)
    target_link_libraries(shm4_phase1b_test PRIVATE ws2_32 psapi winmm)
else()
    target_link_libraries(shm4_phase1b_test PRIVATE Threads::Threads rt)
endif()
add_executable(shm4_bench_test test/shm4_bench_test.cpp)
target_link_libraries(shm4_bench_test PRIVATE shm_ipc)

if(SHM_IPC_STRICT_WARNINGS)
    target_compile_options(shm4_bench_test PRIVATE
        $<$<CXX_COMPILER_ID:MSVC>:/W4 /WX>
        $<$<NOT:$<CXX_COMPILER_ID:MSVC>>:-Wall -Wextra -Werror>
    )
endif()

if(WIN32)
    target_link_libraries(shm4_bench_test PRIVATE ws2_32 psapi winmm)
else()
    target_link_libraries(shm4_bench_test PRIVATE Threads::Threads rt)
endif()
