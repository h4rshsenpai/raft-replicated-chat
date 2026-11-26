#include "chat_service_impl.hpp"

#include <iostream>
#include <mutex>

namespace distchat {

namespace {

AckStatus to_proto_ack_status(SendResult::Status st) {
    switch (st) {
        case SendResult::Status::COMMITTED: return ACK_STATUS_COMMITTED;
        case SendResult::Status::DUPLICATE: return ACK_STATUS_DUPLICATE;
        case SendResult::Status::NOT_OWNER: return ACK_STATUS_NOT_OWNER;
        case SendResult::Status::NO_QUORUM: return ACK_STATUS_NO_QUORUM;
        case SendResult::Status::INVALID_REQUEST:
        case SendResult::Status::INTERNAL_ERROR:
        default:
            return ACK_STATUS_INTERNAL_ERROR;
    }
}

} // namespace

ChatServiceImpl::ChatServiceImpl(std::shared_ptr<RoomEngine> engine)
    : engine_(std::move(engine)) {}

grpc::Status ChatServiceImpl::ChatStream(
    grpc::ServerContext* context,
    grpc::ServerReaderWriter<ServerFrame, ClientFrame>* stream) {

    // gRPC C++ sync ServerReaderWriter allows 1 concurrent Read() and 1 concurrent Write(),
    // but NEVER concurrent Write() calls from different threads (e.g., room broadcast + ACK).
    // All stream->Write() calls for this client MUST acquire write_mu.
    auto write_mu = std::make_shared<std::mutex>();
    auto stream_alive = std::make_shared<std::atomic<bool>>(true);

    std::string subscribed_room;
    std::string connected_client_id;
    uint64_t sub_token = 0;

    auto safe_write = [stream, write_mu, stream_alive](const ServerFrame& frame) {
        if (!stream_alive->load(std::memory_order_acquire)) return;
        std::lock_guard<std::mutex> lk(*write_mu);
        if (!stream_alive->load(std::memory_order_acquire)) return;
        if (!stream->Write(frame)) {
            stream_alive->store(false, std::memory_order_release);
        }
    };

    ClientFrame req;
    while (!context->IsCancelled() && stream->Read(&req)) {
        if (req.has_connect()) {
            const auto& c = req.connect();
            if (c.client_id().empty() || c.room_id().empty()) {
                ServerFrame err;
                err.mutable_error()->set_code("INVALID_CONNECT");
                err.mutable_error()->set_message("client_id and room_id are required");
                safe_write(err);
                continue;
            }

            // If switching rooms on the same stream, unsubscribe from previous room.
            if (sub_token != 0 && !subscribed_room.empty()) {
                engine_->unsubscribe(subscribed_room, sub_token);
                sub_token = 0;
            }

            subscribed_room = c.room_id();
            connected_client_id = c.client_id();

            sub_token = engine_->subscribe_and_catchup(
                subscribed_room,
                connected_client_id,
                c.last_seq(),
                [safe_write](const LogRecord& rec) {
                    ServerFrame frame;
                    auto* msg = frame.mutable_message();
                    msg->set_room_id(rec.room_id);
                    msg->set_seq(rec.seq);
                    msg->set_msg_id(rec.msg_id);
                    msg->set_sender_id(rec.sender_id);
                    msg->set_body(rec.body);
                    msg->set_server_timestamp_ms(rec.server_timestamp_ms);
                    safe_write(frame);
                });
        } else if (req.has_send_msg()) {
            const auto& s = req.send_msg();
            SendResult res = engine_->handle_send(
                s.room_id(), s.client_id(), s.msg_id(), s.body());

            if (res.ack_dropped_simulated) {
                std::cerr << "[FAULT_INJECT] Dropped ACK for msg_id=" << res.msg_id
                          << " room=" << res.room_id << " seq=" << res.seq << "\n";
                continue;
            }

            ServerFrame ack_frame;
            auto* ack = ack_frame.mutable_ack();
            ack->set_msg_id(res.msg_id);
            ack->set_room_id(res.room_id);
            ack->set_seq(res.seq);
            ack->set_status(to_proto_ack_status(res.status));
            ack->set_detail(res.detail);
            ack->set_owner_hint(res.owner_hint);
            safe_write(ack_frame);
        } else if (req.has_ping()) {
            // Keepalive no-op; stream remains open.
        }
    }

    stream_alive->store(false, std::memory_order_release);
    if (sub_token != 0 && !subscribed_room.empty()) {
        engine_->unsubscribe(subscribed_room, sub_token);
    }

    return grpc::Status::OK;
}

} // namespace distchat
