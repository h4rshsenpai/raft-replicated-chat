CXX := g++
CXXFLAGS := -std=c++17 -O2 -Wall -Wextra -pthread -Iinclude -Igenerated

PROTOC := protoc
GRPC_CPP_PLUGIN := $(shell which grpc_cpp_plugin)

PKG_CFLAGS := $(shell pkg-config --cflags grpc++ protobuf 2>/dev/null)
PKG_LIBS := $(shell pkg-config --libs grpc++ protobuf 2>/dev/null)

GEN_SRCS := generated/chat.pb.cc generated/chat.grpc.pb.cc
GEN_OBJS := generated/chat.pb.o generated/chat.grpc.pb.o

.PHONY: all test clean proto

all: test_room_engine chat_server chat_client

test: test_room_engine
	./test_room_engine

test_room_engine: tests/test_room_engine.cpp src/room_engine.cpp src/local_stubs.cpp
	$(CXX) $(CXXFLAGS) -o $@ $^

proto: $(GEN_SRCS)

generated/chat.pb.cc generated/chat.grpc.pb.cc: proto/chat.proto
	mkdir -p generated
	$(PROTOC) -Iproto --cpp_out=generated --grpc_out=generated --plugin=protoc-gen-grpc=$(GRPC_CPP_PLUGIN) proto/chat.proto

chat_server: $(GEN_SRCS) src/server_main.cpp src/chat_service_impl.cpp src/room_engine.cpp src/local_stubs.cpp
	$(CXX) $(CXXFLAGS) $(PKG_CFLAGS) -o $@ $^ $(PKG_LIBS)

chat_client: $(GEN_SRCS) src/client_main.cpp
	$(CXX) $(CXXFLAGS) $(PKG_CFLAGS) -o $@ $^ $(PKG_LIBS)

clean:
	rm -rf generated test_room_engine chat_server chat_client data
