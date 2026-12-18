cmake_minimum_required(VERSION 3.14)
project(ShmIPC LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)
find_package(Boost QUIET)

add_library(shm_ipc INTERFACE)
if(MSVC)
    target_compile_options(shm_ipc INTERFACE /EHsc)
endif()
target_include_directories(shm_ipc INTERFACE
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
)
if(Boost_FOUND)
    target_include_directories(shm_ipc INTERFACE ${Boost_INCLUDE_DIRS})
endif()

add_executable(shm_ring_test test/shm_ring_test.cpp)
target_link_libraries(shm_ring_test PRIVATE shm_ipc)

if(WIN32)
    target_link_libraries(shm_ring_test PRIVATE ws2_32 psapi winmm)
else()
    target_link_libraries(shm_ring_test PRIVATE Threads::Threads rt)
endif()
