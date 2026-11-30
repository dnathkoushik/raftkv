cmake_minimum_required(VERSION 3.20)
project(raftkv LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE RelWithDebInfo)
endif()

option(RAFTKV_SANITIZE "Build everything with AddressSanitizer and UndefinedBehaviorSanitizer" OFF)
if(RAFTKV_SANITIZE)
  add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer -fno-sanitize-recover=undefined)
  add_link_options(-fsanitize=address,undefined)
endif()

set(RAFTKV_WARNINGS -Wall -Wextra -Wpedantic -Werror)

add_library(raftkv
  src/raft/node.cpp
  src/kv/command.cpp
  src/kv/state_machine.cpp
  src/kv/server.cpp
  src/sim/linearizability.cpp
)
target_include_directories(raftkv PUBLIC src)
target_compile_options(raftkv PRIVATE ${RAFTKV_WARNINGS})

include(CTest)
if(BUILD_TESTING)
  include(FetchContent)
  FetchContent_Declare(googletest
    URL https://github.com/google/googletest/archive/refs/tags/v1.15.2.tar.gz
    DOWNLOAD_EXTRACT_TIMESTAMP TRUE)
  set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
  FetchContent_MakeAvailable(googletest)

  add_executable(raftkv_tests
    test/raft_test.cpp
    test/kv_test.cpp
    test/linearizability_test.cpp
  )
  target_link_libraries(raftkv_tests PRIVATE raftkv GTest::gtest_main)
  target_compile_options(raftkv_tests PRIVATE ${RAFTKV_WARNINGS})
  include(GoogleTest)
  gtest_discover_tests(raftkv_tests DISCOVERY_TIMEOUT 60)
endif()
