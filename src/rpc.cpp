#include "rpc.h"
#include "room.h"

#include <iostream>
#include <stdexcept>
#include <syncstream>
#include <thread>

using namespace std;

namespace distchat {

namespace {

template <typename Function>
// finds the room and turns its exceptions into grpc status codes
grpc::Status handle(const RoomMap& rooms, const string& room_id, Function function) {
    const auto room = rooms.find(room_id);
    if (room == rooms.end()) {
        return {grpc::StatusCode::NOT_FOUND, "Unknown room"};
    }
    try {
        function(*room->second);
        return grpc::Status::OK;
    } catch (const invalid_argument& error) {
        return {grpc::StatusCode::INVALID_ARGUMENT, error.what()};
    } catch (const overflow_error& error) {
        return {grpc::StatusCode::RESOURCE_EXHAUSTED, error.what()};
    } catch (const exception& error) {
        osyncstream(cerr) << "room=" << room_id << " request_error=" << error.what() << '\n';
        return {grpc::StatusCode::UNAVAILABLE, error.what()};
    }
}

}

grpc::Status Services::GetRoomInfo(grpc::ServerContext*, const v1::RoomRequest* request,
                                  v1::RoomInfo* response) {
    return handle(rooms_, request->room_id(), [&](Room& room) { *response = room.info(); });
}

grpc::Status Services::Chat(
    grpc::ServerContext* context,
    grpc::ServerReaderWriter<v1::ServerEvent, v1::ClientEvent>* stream) {
    v1::ClientEvent first;
    if (!stream->Read(&first) || !first.has_open()) {
        return {grpc::StatusCode::INVALID_ARGUMENT, "First chat event must be Open"};
    }
    const auto found = rooms_.find(first.open().room_id());
    if (found == rooms_.end()) {
        v1::ServerEvent event;
        event.mutable_error()->set_code(v1::Error::UNKNOWN_ROOM);
        event.mutable_error()->set_description("Unknown room");
        stream->Write(event);
        return {grpc::StatusCode::NOT_FOUND, "Unknown room"};
    }
    auto& room = *found->second;
    shared_ptr<ChatSession> session;
    try {
        session = room.open(first.open());
        if (session->closed()) {
            while (auto event = session->next()) {
                if (!stream->Write(*event)) {
                    break;
                }
            }
            return session->status();
        }
        session->attach_cancel([context] { context->TryCancel(); });
        jthread writer([&] {
            try {
                while (auto event = session->next()) {
                    if (!stream->Write(*event)) {
                        session->abort({grpc::StatusCode::CANCELLED, "Client stopped reading"});
                        break;
                    }
                    room.output_drained();
                }
                if (!session->status().ok()) {
                    session->interrupt();
                }
            } catch (const exception& error) {
                session->abort({grpc::StatusCode::INTERNAL, error.what()});
            }
        });
        try {
            v1::ClientEvent event;
            while (stream->Read(&event)) {
                room.submit(session, event);
            }
            room.close(session);
        } catch (const exception& error) {
            session->abort({grpc::StatusCode::UNAVAILABLE, error.what()});
        }
        writer.join();
        session->detach();
        const auto status = session->status();
        // client left but nothing broke, report cancelled instead of ok
        if (context->IsCancelled() && status.ok()) {
            return {grpc::StatusCode::CANCELLED, "Chat cancelled"};
        }
        return status;
    } catch (const exception& error) {
        if (session) {
            session->abort({grpc::StatusCode::UNAVAILABLE, error.what()});
            session->detach();
        }
        osyncstream(cerr) << "chat_error=" << error.what() << '\n';
        return {grpc::StatusCode::UNAVAILABLE, error.what()};
    }
}

grpc::Status Services::RequestVote(grpc::ServerContext*, const v1::VoteRequest* request,
                                  v1::VoteResponse* response) {
    return handle(rooms_, request->room_id(), [&](Room& room) { *response = room.vote(*request); });
}

grpc::Status Services::AppendEntries(grpc::ServerContext*, const v1::AppendRequest* request,
                                    v1::AppendResponse* response) {
    return handle(rooms_, request->room_id(), [&](Room& room) { *response = room.append(*request); });
}

}
