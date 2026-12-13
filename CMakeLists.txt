cmake_minimum_required(VERSION 3.16)
project(pgaslite VERSION 0.1.0 LANGUAGES CXX)

option(PGASLITE_BUILD_TESTS "Build pgaslite tests" ON)
option(PGASLITE_BUILD_EXAMPLES "Build pgaslite examples" ON)
option(PGASLITE_BUILD_BENCH "Build the pgaslite benchmark" ON)

find_package(Protobuf CONFIG REQUIRED)
find_package(gRPC CONFIG REQUIRED)
find_package(Threads REQUIRED)

set(PGASLITE_PROTO_DIR "${CMAKE_CURRENT_SOURCE_DIR}/proto")
set(PGASLITE_GENERATED_DIR "${CMAKE_CURRENT_BINARY_DIR}/generated")
set(PGASLITE_PROTO "${PGASLITE_PROTO_DIR}/region.proto")
set(PGASLITE_PROTO_SOURCES
    "${PGASLITE_GENERATED_DIR}/region.pb.cc"
    "${PGASLITE_GENERATED_DIR}/region.grpc.pb.cc"
)
set(PGASLITE_PROTO_HEADERS
    "${PGASLITE_GENERATED_DIR}/region.pb.h"
    "${PGASLITE_GENERATED_DIR}/region.grpc.pb.h"
)

add_custom_command(
    OUTPUT ${PGASLITE_PROTO_SOURCES} ${PGASLITE_PROTO_HEADERS}
    COMMAND ${CMAKE_COMMAND} -E make_directory "${PGASLITE_GENERATED_DIR}"
    COMMAND $<TARGET_FILE:protobuf::protoc>
        "--proto_path=${PGASLITE_PROTO_DIR}"
        "--cpp_out=${PGASLITE_GENERATED_DIR}"
        "--grpc_out=${PGASLITE_GENERATED_DIR}"
        "--plugin=protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin>"
        "${PGASLITE_PROTO}"
    DEPENDS
        "${PGASLITE_PROTO}"
        protobuf::protoc
        gRPC::grpc_cpp_plugin
    VERBATIM
)

add_library(pgaslite
    src/pgaslite.cpp
    src/pgas.cpp
    src/transport.cpp
    src/common/net.cpp
    src/index/block_index.cpp
    src/membership/coordinator.cpp
    src/membership/bootstrap.cpp
    src/store/heap_store.cpp
    src/store/segment_store.cpp
    src/strategies/baseline.cpp
    src/transport/server.cpp
    src/transport/client.cpp
    ${PGASLITE_PROTO_SOURCES}
    ${PGASLITE_PROTO_HEADERS}
)
add_library(pgaslite::pgaslite ALIAS pgaslite)
target_include_directories(pgaslite
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:include>
    PRIVATE
        "${CMAKE_CURRENT_SOURCE_DIR}/src"
        "${PGASLITE_GENERATED_DIR}"
)
target_compile_features(pgaslite PUBLIC cxx_std_17)
target_link_libraries(pgaslite
    PRIVATE
        gRPC::grpc++
        protobuf::libprotobuf
        Threads::Threads
)

if(WIN32)
    target_sources(pgaslite PRIVATE
        src/platform/shared_segment_win32.cpp
        src/shm/local_peers.cpp
    )
    set_target_properties(pgaslite PROPERTIES WINDOWS_EXPORT_ALL_SYMBOLS ON)
else()
    target_sources(pgaslite PRIVATE
        src/platform/shared_segment_posix.cpp
        src/shm/local_peers.cpp
    )
    if(NOT APPLE)
        target_link_libraries(pgaslite PRIVATE rt)
    endif()
endif()

# Tests and demos that use the internal network layer (src/) directly.
function(pgaslite_use_internals target)
    target_include_directories(${target} PRIVATE
        "${CMAKE_CURRENT_SOURCE_DIR}/src"
        "${PGASLITE_GENERATED_DIR}"
    )
    target_link_libraries(${target} PRIVATE
        pgaslite::pgaslite
        gRPC::grpc++
        protobuf::libprotobuf
        Threads::Threads
    )
endfunction()

if(PGASLITE_BUILD_TESTS)
    enable_testing()
    add_executable(pgaslite_tests tests/pgas_tests.cpp)
    target_link_libraries(pgaslite_tests PRIVATE pgaslite::pgaslite)
    add_test(NAME pgaslite_tests COMMAND pgaslite_tests)

    add_executable(pgaslite_transport_tests tests/transport_tests.cpp)
    target_link_libraries(pgaslite_transport_tests PRIVATE pgaslite::pgaslite)
    add_test(NAME pgaslite_transport_tests COMMAND pgaslite_transport_tests)

    add_executable(pgaslite_network_tests tests/network_tests.cpp)
    pgaslite_use_internals(pgaslite_network_tests)
    add_test(NAME pgaslite_network_tests COMMAND pgaslite_network_tests)

    add_executable(pgaslite_barrier_tests tests/barrier_tests.cpp)
    pgaslite_use_internals(pgaslite_barrier_tests)
    add_test(NAME pgaslite_barrier_tests COMMAND pgaslite_barrier_tests)
    
    add_executable(pgaslite_index_tests tests/index_tests.cpp)
    pgaslite_use_internals(pgaslite_index_tests)
    add_test(NAME pgaslite_index_tests COMMAND pgaslite_index_tests)

    add_executable(pgaslite_membership_tests tests/membership_tests.cpp)
    pgaslite_use_internals(pgaslite_membership_tests)
    add_test(NAME pgaslite_membership_tests COMMAND pgaslite_membership_tests)

    add_executable(pgaslite_process_state_tests tests/process_state_tests.cpp)
    pgaslite_use_internals(pgaslite_process_state_tests)
    add_test(NAME pgaslite_process_state_tests COMMAND pgaslite_process_state_tests)
    set_tests_properties(pgaslite_process_state_tests PROPERTIES TIMEOUT 30)

    if(NOT WIN32)
        add_executable(pgaslite_api_tests tests/api_tests.cpp)
        target_link_libraries(pgaslite_api_tests PRIVATE pgaslite::pgaslite)
        add_test(NAME pgaslite_api_tests COMMAND pgaslite_api_tests)

        add_executable(pgaslite_conformance_tests tests/conformance_tests.cpp)
        target_link_libraries(pgaslite_conformance_tests PRIVATE pgaslite::pgaslite)
        add_test(NAME pgaslite_conformance_tests COMMAND pgaslite_conformance_tests)

        add_executable(pgaslite_failure_tests tests/failure_tests.cpp)
        target_link_libraries(pgaslite_failure_tests PRIVATE pgaslite::pgaslite)
        add_test(NAME pgaslite_failure_tests COMMAND pgaslite_failure_tests)

        add_executable(pgaslite_segment_tests tests/segment_tests.cpp)
        pgaslite_use_internals(pgaslite_segment_tests)
        add_test(NAME pgaslite_segment_tests COMMAND pgaslite_segment_tests)

        add_executable(pgaslite_layout_tests tests/layout_tests.cpp)
        pgaslite_use_internals(pgaslite_layout_tests)
        add_test(NAME pgaslite_layout_tests COMMAND pgaslite_layout_tests)

        add_executable(pgaslite_lock_tests tests/lock_tests.cpp)
        pgaslite_use_internals(pgaslite_lock_tests)
        add_test(NAME pgaslite_lock_tests COMMAND pgaslite_lock_tests)

        add_executable(pgaslite_mode_b_tests tests/mode_b_tests.cpp)
        target_link_libraries(pgaslite_mode_b_tests PRIVATE pgaslite::pgaslite)
        add_test(NAME pgaslite_mode_b_tests COMMAND pgaslite_mode_b_tests)

        add_executable(pgaslite_mode_b_failure_tests tests/mode_b_failure_tests.cpp)
        pgaslite_use_internals(pgaslite_mode_b_failure_tests)
        add_test(NAME pgaslite_mode_b_failure_tests COMMAND pgaslite_mode_b_failure_tests)
    else()
        add_executable(pgaslite_shared_segment_windows_tests tests/shared_segment_windows_tests.cpp)
        pgaslite_use_internals(pgaslite_shared_segment_windows_tests)
        add_test(NAME pgaslite_shared_segment_windows_tests
            COMMAND pgaslite_shared_segment_windows_tests)
    endif()
endif()

if(PGASLITE_BUILD_EXAMPLES)
    add_executable(pgaslite_lan_chain examples/lan_chain.cpp)
    target_link_libraries(pgaslite_lan_chain PRIVATE pgaslite::pgaslite)
    add_executable(pgaslite_lan_demo examples/lan_demo.cpp)
    target_link_libraries(pgaslite_lan_demo PRIVATE pgaslite::pgaslite)
    add_executable(pgaslite_example examples/basic.cpp)
    target_link_libraries(pgaslite_example PRIVATE pgaslite::pgaslite)

    add_executable(pgaslite_owner examples/owner.cpp)
    target_link_libraries(pgaslite_owner PRIVATE pgaslite::pgaslite)

    add_executable(pgaslite_client examples/client.cpp)
    target_link_libraries(pgaslite_client PRIVATE pgaslite::pgaslite)

    add_executable(pgaslite_peer_demo examples/peer_demo.cpp)
    target_link_libraries(pgaslite_peer_demo PRIVATE pgaslite::pgaslite)

    add_executable(pgaslite_api_demo examples/api_demo.cpp)
    target_link_libraries(pgaslite_api_demo PRIVATE pgaslite::pgaslite)

    add_executable(pgaslite_net_owner examples/net_owner.cpp)
    pgaslite_use_internals(pgaslite_net_owner)

    add_executable(pgaslite_net_client examples/net_client.cpp)
    pgaslite_use_internals(pgaslite_net_client)

    add_executable(pgaslite_transport_benchmark examples/transport_benchmark.cpp)
    pgaslite_use_internals(pgaslite_transport_benchmark)
endif()

if(PGASLITE_BUILD_BENCH)
    add_executable(pgaslite_bench bench/bench.cpp)
    target_link_libraries(pgaslite_bench PRIVATE pgaslite::pgaslite)

    if(PGASLITE_BUILD_TESTS AND NOT WIN32)
        add_test(NAME pgaslite_bench_smoke
            COMMAND sh "${CMAKE_CURRENT_SOURCE_DIR}/scripts/bench_smoke.sh"
                $<TARGET_FILE:pgaslite_bench> "${CMAKE_CURRENT_BINARY_DIR}/bench_smoke")
        set_tests_properties(pgaslite_bench_smoke PROPERTIES TIMEOUT 120)
    endif()
endif()

include(GNUInstallDirs)
if(PGASLITE_BUILD_TESTS AND PGASLITE_BUILD_EXAMPLES)
    find_package(Python3 COMPONENTS Interpreter QUIET)
    if(Python3_Interpreter_FOUND)
        add_test(NAME pgaslite_lan_startup_tests
            COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/tests/lan_startup_tests.py"
                    $<TARGET_FILE:pgaslite_lan_demo>)
        set_tests_properties(pgaslite_lan_startup_tests PROPERTIES TIMEOUT 120)
        add_test(NAME pgaslite_lan_chain_tests
            COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/tests/lan_chain_tests.py"
                    $<TARGET_FILE:pgaslite_lan_chain>)
        set_tests_properties(pgaslite_lan_chain_tests PROPERTIES TIMEOUT 90)
    else()
        message(STATUS "Python3 not found: LAN subprocess tests are not registered")
    endif()
endif()
install(TARGETS pgaslite EXPORT pgasliteTargets
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
)
install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
install(EXPORT pgasliteTargets
    FILE pgasliteTargets.cmake
    NAMESPACE pgaslite::
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/pgaslite
)
