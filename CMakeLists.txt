cmake_minimum_required(VERSION 3.16)
project(distributed_chat LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Always build the pure C++17 unit test (no gRPC dependency)
add_executable(test_room_engine
    tests/test_room_engine.cpp
    src/room_engine.cpp
    src/local_stubs.cpp
)
target_include_directories(test_room_engine PRIVATE include)
find_package(Threads REQUIRED)
target_link_libraries(test_room_engine PRIVATE Threads::Threads)

# Build gRPC + Protobuf targets
find_package(Protobuf CONFIG QUIET)
if(NOT Protobuf_FOUND)
    find_package(Protobuf REQUIRED)
endif()

find_package(gRPC CONFIG QUIET)
if(NOT gRPC_FOUND)
    find_package(PkgConfig REQUIRED)
    pkg_check_modules(GRPC REQUIRED grpc++)
    pkg_check_modules(PROTOBUF REQUIRED protobuf)
endif()

set(PROTO_FILE "${CMAKE_CURRENT_SOURCE_DIR}/proto/chat.proto")
set(GEN_DIR "${CMAKE_CURRENT_BINARY_DIR}/generated")
file(MAKE_DIRECTORY "${GEN_DIR}")

set(PROTO_SRCS "${GEN_DIR}/chat.pb.cc" "${GEN_DIR}/chat.grpc.pb.cc")
set(PROTO_HDRS "${GEN_DIR}/chat.pb.h" "${GEN_DIR}/chat.grpc.pb.h")

find_program(PROTOC_BIN protoc REQUIRED)
find_program(GRPC_CPP_PLUGIN grpc_cpp_plugin REQUIRED)

add_custom_command(
    OUTPUT ${PROTO_SRCS} ${PROTO_HDRS}
    COMMAND ${PROTOC_BIN}
    ARGS --grpc_out=${GEN_DIR}
         --cpp_out=${GEN_DIR}
         -I ${CMAKE_CURRENT_SOURCE_DIR}/proto
         --plugin=protoc-gen-grpc=${GRPC_CPP_PLUGIN}
         ${PROTO_FILE}
    DEPENDS ${PROTO_FILE}
    COMMENT "Generating C++ Protobuf and gRPC sources from chat.proto"
)

add_library(chat_proto STATIC ${PROTO_SRCS})
target_include_directories(chat_proto PUBLIC ${GEN_DIR})
if(gRPC_FOUND)
    target_link_libraries(chat_proto PUBLIC gRPC::grpc++ protobuf::libprotobuf)
else()
    target_include_directories(chat_proto PUBLIC ${GRPC_INCLUDE_DIRS} ${PROTOBUF_INCLUDE_DIRS})
    target_link_libraries(chat_proto PUBLIC ${GRPC_LIBRARIES} ${PROTOBUF_LIBRARIES})
endif()

add_executable(chat_server
    src/server_main.cpp
    src/chat_service_impl.cpp
    src/room_engine.cpp
    src/local_stubs.cpp
)
target_include_directories(chat_server PRIVATE include)
target_link_libraries(chat_server PRIVATE chat_proto Threads::Threads)

add_executable(chat_client
    src/client_main.cpp
)
target_include_directories(chat_client PRIVATE include)
target_link_libraries(chat_client PRIVATE chat_proto Threads::Threads)
