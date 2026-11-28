#pragma once

#include "chat.grpc.pb.h"
#include "channel.h"

#include <grpcpp/grpcpp.h>

#include <memory>
#include <string>

namespace distchat {

class Room;

class Services final : public v1::ChatService::Service, public v1::ReplicationService::Service {
public:
    explicit Services(Room& room) : room_(room) {}

    grpc::Status GetRoomInfo(grpc::ServerContext*, const v1::RoomRequest*,
                             v1::RoomInfo*) override;
    grpc::Status Chat(grpc::ServerContext*,
                       grpc::ServerReaderWriter<v1::ServerEvent, v1::ClientEvent>*) override;
    grpc::Status RequestVote(grpc::ServerContext*, const v1::VoteRequest*,
                             v1::VoteResponse*) override;
    grpc::Status AppendEntries(grpc::ServerContext*, const v1::AppendRequest*,
                               v1::AppendResponse*) override;

private:
    Room& room_;
};

}
