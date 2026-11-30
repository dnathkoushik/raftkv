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
  src/raft/file_storage.cpp
  src/kv/command.cpp
  src/kv/state_machine.cpp
  src/kv/server.cpp
  src/sim/linearizability.cpp
  src/sim/cluster.cpp
  src/net/wire.cpp
  src/net/runtime.cpp
)
target_include_directories(raftkv PUBLIC src)
target_compile_options(raftkv PRIVATE ${RAFTKV_WARNINGS})

find_package(Threads REQUIRED)
foreach(tool raftkv_server raftkv_cli raftkv_sim)
  add_executable(${tool} tools/${tool}.cpp)
  target_link_libraries(${tool} PRIVATE raftkv Threads::Threads)
  target_compile_options(${tool} PRIVATE ${RAFTKV_WARNINGS})
endforeach()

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
    test/simulation_test.cpp
    test/file_storage_test.cpp
    test/wire_test.cpp
  )
  target_link_libraries(raftkv_tests PRIVATE raftkv GTest::gtest_main)
  target_compile_options(raftkv_tests PRIVATE ${RAFTKV_WARNINGS})
  include(GoogleTest)
  gtest_discover_tests(raftkv_tests DISCOVERY_TIMEOUT 60)

  # A wider sweep than the unit tests run. Sanitizer builds run the
  # simulator about ten times slower, so they sweep a fifth of the seeds.
  if(RAFTKV_SANITIZE)
    set(sweep 100)
  else()
    set(sweep 500)
  endif()
  math(EXPR sweep_small "${sweep} * 3 / 5")
  math(EXPR sweep_large "${sweep} * 2")
  add_test(NAME sim_5_nodes COMMAND raftkv_sim --seeds 1-${sweep})
  add_test(NAME sim_3_nodes COMMAND raftkv_sim --seeds 1-${sweep} --nodes 3)
  add_test(NAME sim_one_entry_per_append COMMAND raftkv_sim --seeds 1-${sweep_small} --max-entries 1)
  add_test(NAME sim_crash_after_transition
           COMMAND raftkv_sim --seeds 1-${sweep_large} --crash-after-transition 0.2 --max-entries 1)

  # Three real server processes on localhost, killed and restarted.
  add_test(NAME e2e_cluster COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/test/e2e/cluster_test.sh ${CMAKE_CURRENT_BINARY_DIR})
  set_tests_properties(e2e_cluster PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
endif()
