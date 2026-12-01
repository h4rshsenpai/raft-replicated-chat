cmake_minimum_required(VERSION 3.20)
project(distchat VERSION 0.1.0 LANGUAGES CXX)

if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
    message(FATAL_ERROR "Build inside Linux or Ubuntu/WSL2; storage uses POSIX fsync.")
endif()

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Protobuf REQUIRED)
find_package(gRPC CONFIG REQUIRED)
find_package(Threads REQUIRED)

set(PROTO_DIR "${CMAKE_CURRENT_SOURCE_DIR}/proto")
set(GENERATED_DIR "${CMAKE_CURRENT_BINARY_DIR}/generated")
file(MAKE_DIRECTORY "${GENERATED_DIR}")

add_custom_command(
    OUTPUT
        "${GENERATED_DIR}/chat.pb.cc"
        "${GENERATED_DIR}/chat.pb.h"
        "${GENERATED_DIR}/chat.grpc.pb.cc"
        "${GENERATED_DIR}/chat.grpc.pb.h"
    COMMAND protobuf::protoc
    ARGS
        "--proto_path=${PROTO_DIR}"
        "--cpp_out=${GENERATED_DIR}"
        "--grpc_out=${GENERATED_DIR}"
        "--plugin=protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin>"
        "${PROTO_DIR}/chat.proto"
    DEPENDS "${PROTO_DIR}/chat.proto" protobuf::protoc gRPC::grpc_cpp_plugin
    VERBATIM
)

add_library(distchat_proto
    "${GENERATED_DIR}/chat.pb.cc"
    "${GENERATED_DIR}/chat.grpc.pb.cc"
)
target_include_directories(distchat_proto PUBLIC "${GENERATED_DIR}")
target_link_libraries(distchat_proto PUBLIC protobuf::libprotobuf gRPC::grpc++)

add_library(distchat_storage src/wal.cpp)
target_include_directories(distchat_storage PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/src")
target_link_libraries(distchat_storage PUBLIC distchat_proto)

add_library(distchat_raft src/raft.cpp)
target_link_libraries(distchat_raft PUBLIC distchat_storage)

add_library(distchat_runtime src/room.cpp src/rpc.cpp src/chat_history.cpp src/chat_session.cpp)
target_link_libraries(distchat_runtime PUBLIC distchat_raft Threads::Threads)

add_executable(distchat_server src/server_main.cpp)
target_link_libraries(distchat_server PRIVATE distchat_runtime)

add_library(distchat_client_core src/client.cpp)
target_include_directories(distchat_client_core PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/src")
target_link_libraries(distchat_client_core PUBLIC distchat_proto Threads::Threads)
add_executable(distchat_client src/client_main.cpp)
target_link_libraries(distchat_client PRIVATE distchat_client_core)

add_library(distchat_verification src/log_verifier.cpp)
target_link_libraries(distchat_verification PUBLIC distchat_storage)
add_executable(distchat_verify tools/verify_main.cpp)
target_link_libraries(distchat_verify PRIVATE distchat_verification)
add_executable(distchat_demo tools/demo_main.cpp)
target_link_libraries(distchat_demo PRIVATE distchat_verification Threads::Threads)

set(DISTCHAT_TARGETS distchat_storage distchat_raft distchat_runtime distchat_server
    distchat_client_core distchat_client distchat_verification distchat_verify distchat_demo)

include(CTest)
if(BUILD_TESTING)
    add_executable(wal_tests tests/wal_test.cpp)
    target_link_libraries(wal_tests PRIVATE distchat_storage)
    foreach(case IN ITEMS
        replay hard_state suffix_replacement partial_tail corruption
        invalid_records bounds exclusive_open write_failure)
        add_test(NAME "wal.${case}" COMMAND wal_tests "${case}")
        set_tests_properties("wal.${case}" PROPERTIES TIMEOUT 15)
    endforeach()
    add_executable(raft_tests tests/raft_test.cpp)
    target_link_libraries(raft_tests PRIVATE distchat_raft)
    foreach(case IN ITEMS
        activation durable_votes majority_commit current_term_commit heartbeat_prefix
        conflict_repair stale_owner no_majority room_isolation batching malformed_and_stale storage_failure)
        add_test(NAME "raft.${case}" COMMAND raft_tests "${case}")
        set_tests_properties("raft.${case}" PROPERTIES TIMEOUT 15)
    endforeach()
    add_executable(cluster_test tests/cluster_test.cpp)
    target_link_libraries(cluster_test PRIVATE distchat_runtime distchat_client_core)
    add_test(NAME cluster.failover COMMAND cluster_test "$<TARGET_FILE:distchat_server>")
    set_tests_properties(cluster.failover PROPERTIES TIMEOUT 180)
    add_test(NAME cluster.chat COMMAND cluster_test
        "$<TARGET_FILE:distchat_server>" "$<TARGET_FILE:distchat_client>")
    set_tests_properties(cluster.chat PROPERTIES TIMEOUT 300)
    add_test(NAME cluster.rooms COMMAND cluster_test "$<TARGET_FILE:distchat_server>" --rooms)
    set_tests_properties(cluster.rooms PROPERTIES TIMEOUT 300)
    add_test(NAME cluster.failover.unbatched COMMAND cluster_test "$<TARGET_FILE:distchat_server>" --unbatched)
    add_test(NAME cluster.chat.unbatched COMMAND cluster_test
        "$<TARGET_FILE:distchat_server>" "$<TARGET_FILE:distchat_client>" --unbatched)
    add_test(NAME cluster.rooms.unbatched COMMAND cluster_test
        "$<TARGET_FILE:distchat_server>" --rooms --unbatched)
    set_tests_properties(cluster.failover.unbatched cluster.chat.unbatched
        cluster.rooms.unbatched PROPERTIES TIMEOUT 300)
    add_executable(verification_tests tests/verification_test.cpp)
    target_link_libraries(verification_tests PRIVATE distchat_verification)
    foreach(case IN ITEMS prefix invalid_history read_only)
        add_test(NAME "verification.${case}" COMMAND verification_tests "${case}")
        set_tests_properties("verification.${case}" PROPERTIES TIMEOUT 15)
    endforeach()
    list(APPEND DISTCHAT_TARGETS verification_tests)
    add_executable(demo_test tests/demo_test.cpp)
    target_link_libraries(demo_test PRIVATE distchat_storage)
    foreach(mode IN ITEMS batched unbatched)
        add_test(NAME "demo.${mode}" COMMAND demo_test "$<TARGET_FILE:distchat_demo>"
            "$<TARGET_FILE:distchat_server>" "$<TARGET_FILE:distchat_verify>" "${mode}")
        set_tests_properties("demo.${mode}" PROPERTIES TIMEOUT 150)
    endforeach()
    list(APPEND DISTCHAT_TARGETS demo_test)
    add_executable(chat_tests tests/chat_test.cpp)
    target_link_libraries(chat_tests PRIVATE distchat_runtime)
    foreach(case IN ITEMS recovery_and_commit suffix_replacement duplicate_log_ids backpressure)
        add_test(NAME "chat.${case}" COMMAND chat_tests "${case}")
        set_tests_properties("chat.${case}" PROPERTIES TIMEOUT 15)
    endforeach()
    list(APPEND DISTCHAT_TARGETS wal_tests raft_tests cluster_test chat_tests)
    add_executable(client_tests tests/client_test.cpp)
    target_link_libraries(client_tests PRIVATE distchat_client_core distchat_storage)
    foreach(case IN ITEMS lost_ack gap_repair ack_before_delivery)
        add_test(NAME "client.${case}" COMMAND client_tests "${case}")
        set_tests_properties("client.${case}" PROPERTIES TIMEOUT 60)
    endforeach()
    list(APPEND DISTCHAT_TARGETS client_tests)
endif()

foreach(target IN LISTS DISTCHAT_TARGETS)
    target_compile_options(${target} PRIVATE -Wall -Wextra -Wpedantic)
endforeach()
