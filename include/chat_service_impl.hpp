#pragma once

#include "chat.grpc.pb.h"
#include "room_engine.hpp"

#include <grpcpp/grpcpp.h>
#include <memory>

namespace distchat {

class ChatServiceImpl final : public ChatService::Service {
public:
    explicit ChatServiceImpl(std::shared_ptr<RoomEngine> engine);

    grpc::Status ChatStream(
        grpc::ServerContext* context,
        grpc::ServerReaderWriter<ServerFrame, ClientFrame>* stream) override;

private:
    std::shared_ptr<RoomEngine> engine_;
};

} // namespace distchat
