# ST (system test) suite of the submaster HA architecture.
#
# Same idea as yuanrong-datasystem tests/st: every case owns a real
# multi-process cluster (etcd + N mooncake_master processes started with
# --ha_mode=submaster) and drives it through real clients, so the suite is
# only built with etcd support enabled (STORE_USE_ETCD=ON).
#
# Run it with:  ctest -L st            (or the binaries under
#               build/mooncake-store/tests/st/ with --gtest_filter)
# The etcd binary is taken from --etcd_bin / $MOONCAKE_ETCD_BIN / $PATH, the
# master binary from --master_bin / $MOONCAKE_MASTER_BIN / the build tree.
if(NOT STORE_USE_ETCD)
  return()
endif()

# Cluster manager shared by every case (subprocesses, ports, HTTP probes,
# etcd view helpers) plus the base fixture.
file(GLOB ST_CLUSTER_SRCS CONFIGURE_DEPENDS
     "${CMAKE_CURRENT_SOURCE_DIR}/cluster/*.cpp")
add_library(st_cluster STATIC ${ST_CLUSTER_SRCS} common.cpp
                              submaster/submaster_test_base.cpp)
# gtest is PUBLIC: common.h derives the fixture from ::testing::Test, so the
# include directories of the gtest target are needed to compile this library.
target_link_libraries(
  st_cluster PUBLIC mooncake_store ${ETCD_WRAPPER_LIB} JsonCpp::JsonCpp
                    glog::glog gflags::gflags gtest)
target_include_directories(st_cluster PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}")
target_compile_definitions(
  st_cluster PUBLIC MOONCAKE_MASTER_BIN="$<TARGET_FILE:mooncake_master>")
set_target_properties(st_cluster PROPERTIES POSITION_INDEPENDENT_CODE ON)

# Every *_test.cpp under st/submaster/ becomes its own gtest binary, the way
# yuanrong's CMake glob feeds each test file to GoogleTestToCTest.cmake.
file(GLOB ST_SUBMASTER_TEST_SRCS CONFIGURE_DEPENDS
     "${CMAKE_CURRENT_SOURCE_DIR}/submaster/*_test.cpp")
foreach(ST_TEST_SRC IN LISTS ST_SUBMASTER_TEST_SRCS)
  get_filename_component(ST_TEST_NAME "${ST_TEST_SRC}" NAME_WE)
  add_executable(${ST_TEST_NAME} "${ST_TEST_SRC}" test_main.cpp)
  target_link_libraries(${ST_TEST_NAME} PRIVATE st_cluster gtest)
  if(ST_TEST_NAME STREQUAL "submaster_route_watch_test")
    # W4 (compaction reload) is a manual verification case: its etcd
    # stall/compact interleaving is timing-sensitive, so keep it out of CI per
    # docs/analyze/route-watch-loop-ut-design.md. Run it by hand with:
    #   submaster_route_watch_test --gtest_filter='*CompactionReload*'
    add_test(NAME mooncake_store_st_${ST_TEST_NAME}
             COMMAND ${ST_TEST_NAME} --gtest_filter=-*CompactionReload*)
  else()
    add_test(NAME mooncake_store_st_${ST_TEST_NAME} COMMAND ${ST_TEST_NAME})
  endif()
  # A case spawns etcd + masters, waits for a 10 s bootstrap window and a
  # ~30 s client leader-view timeout, so give every binary a generous CTest
  # budget instead of the 1500 s default.
  set_tests_properties(mooncake_store_st_${ST_TEST_NAME}
                       PROPERTIES LABELS "st;submaster" TIMEOUT 3600)
endforeach()

if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  find_package(
    Python3 3.9
    COMPONENTS Interpreter
    QUIET)
  if(Python3_Interpreter_FOUND)
    add_test(NAME mooncake_store_watchdog_ut
             COMMAND ${Python3_EXECUTABLE}
                     ${CMAKE_CURRENT_SOURCE_DIR}/../watchdog_test.py)
    set_tests_properties(mooncake_store_watchdog_ut PROPERTIES LABELS
                                                               "ut;watchdog")
    add_test(
      NAME mooncake_store_st_watchdog
      COMMAND
        ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/watchdog_st.py
        --master $<TARGET_FILE:mooncake_master> --monitor
        ${CMAKE_CURRENT_SOURCE_DIR}/../../tools/mooncake_monitor.py)
    set_tests_properties(
      mooncake_store_st_watchdog PROPERTIES LABELS "st;submaster;watchdog"
                                            TIMEOUT 240 SKIP_RETURN_CODE 77)
    add_test(
      NAME mooncake_store_st_watchdog_dual
      COMMAND
        ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/watchdog_st.py
        --master $<TARGET_FILE:mooncake_master> --monitor
        ${CMAKE_CURRENT_SOURCE_DIR}/../../tools/mooncake_monitor.py --fault
        dual)
    set_tests_properties(
      mooncake_store_st_watchdog_dual
      PROPERTIES LABELS "st;submaster;watchdog" TIMEOUT 240 SKIP_RETURN_CODE 77)
    add_test(
      NAME mooncake_store_st_watchdog_guardrails
      COMMAND
        ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/watchdog_st.py
        --master $<TARGET_FILE:mooncake_master> --monitor
        ${CMAKE_CURRENT_SOURCE_DIR}/../../tools/mooncake_monitor.py --fault
        guardrails)
    set_tests_properties(
      mooncake_store_st_watchdog_guardrails
      PROPERTIES LABELS "st;submaster;watchdog" TIMEOUT 180 SKIP_RETURN_CODE 77)
    add_test(
      NAME mooncake_store_st_watchdog_restart_budget
      COMMAND
        ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/watchdog_st.py
        --master $<TARGET_FILE:mooncake_master> --monitor
        ${CMAKE_CURRENT_SOURCE_DIR}/../../tools/mooncake_monitor.py --fault
        restart-budget)
    set_tests_properties(
      mooncake_store_st_watchdog_restart_budget
      PROPERTIES LABELS "st;submaster;watchdog" TIMEOUT 120 SKIP_RETURN_CODE 77)
    if(MOONCAKE_ENABLE_TEST_FAILPOINTS)
      add_executable(submaster_watchdog_client watchdog_client.cpp)
      target_link_libraries(submaster_watchdog_client PRIVATE mooncake_store
                                                              glog::glog)
      add_test(
        NAME mooncake_store_st_watchdog_business
        COMMAND
          ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/watchdog_st.py
          --master $<TARGET_FILE:mooncake_master> --monitor
          ${CMAKE_CURRENT_SOURCE_DIR}/../../tools/mooncake_monitor.py --fault
          business --client $<TARGET_FILE:submaster_watchdog_client>)
      set_tests_properties(
        mooncake_store_st_watchdog_business
        PROPERTIES LABELS "st;submaster;watchdog" TIMEOUT 300 SKIP_RETURN_CODE
                   77)
      add_test(
        NAME mooncake_store_st_watchdog_peer_unreachable
        COMMAND
          ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/watchdog_st.py
          --master $<TARGET_FILE:mooncake_master> --monitor
          ${CMAKE_CURRENT_SOURCE_DIR}/../../tools/mooncake_monitor.py --fault
          peer --client $<TARGET_FILE:submaster_watchdog_client>)
      set_tests_properties(
        mooncake_store_st_watchdog_peer_unreachable
        PROPERTIES LABELS "st;submaster;watchdog" TIMEOUT 240 SKIP_RETURN_CODE
                   77)
      add_test(
        NAME mooncake_store_st_watchdog_cvm
        COMMAND
          ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/watchdog_st.py
          --master $<TARGET_FILE:mooncake_master> --monitor
          ${CMAKE_CURRENT_SOURCE_DIR}/../../tools/mooncake_monitor.py --fault
          cvm)
      set_tests_properties(
        mooncake_store_st_watchdog_cvm
        PROPERTIES LABELS "st;submaster;watchdog" TIMEOUT 240 SKIP_RETURN_CODE
                   77)
    endif()
  endif()
endif()
