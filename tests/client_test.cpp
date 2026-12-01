#include "client.h"
#include "test_support.h"

#include <array>
#include <mutex>
#include <sstream>
#include <thread>
#include <vector>

namespace {

using namespace distchat;
using namespace distchat::test;
using namespace std::chrono_literals;

class ScriptedOwner final : public v1::ChatService::Service {
public:
    explicit ScriptedOwner(bool gap, bool ack_first) : gap_(gap), ack_first_(ack_first) {}

    grpc::Status GetRoomInfo(grpc::ServerContext*, const v1::RoomRequest*, v1::RoomInfo* info) override {
        info->set_room_id("general");
        info->set_leader_id("a");
        info->set_ready(true);
        return grpc::Status::OK;
    }

    grpc::Status Chat(grpc::ServerContext*,
                      grpc::ServerReaderWriter<v1::ServerEvent, v1::ClientEvent>* stream) override {
        try {
            v1::ClientEvent event;
            check(stream->Read(&event) && event.has_open(), "Client did not send Open");
            std::size_t attempt = 0;
            {
                std::lock_guard lock(mutex_);
                opens_.push_back(event.open());
                attempt = opens_.size();
            }
            v1::ServerEvent ready;
            ready.mutable_ready()->set_room_id("general");
            if (!stream->Write(ready)) {
                return grpc::Status::OK;
            }
            if (gap_ && attempt == 1) {
                deliver(stream, 1, "first");
                deliver(stream, 1, "first");
                deliver(stream, 3, "gap");
                stream->Read(&event);
                return grpc::Status::OK;
            }
            if (gap_) {
                deliver(stream, 2, "second");
                deliver(stream, 3, "third");
            }
            while (stream->Read(&event)) {
                check(event.has_send(), "Unexpected client event");
                {
                    std::lock_guard lock(mutex_);
                    sends_.push_back(event.send());
                }
                const auto sequence = gap_ ? 4U : 1U;
                if (!ack_first_) {
                    deliver(stream, sequence, event.send().payload(), event.send().message_id());
                    if (!gap_ && attempt == 1) {
                        return {grpc::StatusCode::UNAVAILABLE, "Deliberately lost ACK"};
                    }
                }
                v1::ServerEvent ack;
                ack.mutable_ack()->set_message_id(event.send().message_id());
                ack.mutable_ack()->set_room_seq(sequence);
                if (!stream->Write(ack)) {
                    break;
                }
                if (ack_first_) {
                    std::this_thread::sleep_for(150ms);
                    deliver(stream, sequence, event.send().payload(), event.send().message_id());
                }
            }
            return grpc::Status::OK;
        } catch (const std::exception& error) {
            std::lock_guard lock(mutex_);
            failure_ = error.what();
            return {grpc::StatusCode::INTERNAL, failure_};
        }
    }

    void verify(const std::string& id, bool gap) {
        std::lock_guard lock(mutex_);
        check(failure_.empty(), failure_);
        check(!opens_.empty() && opens_[0].after_seq() == 0, "Client did not open from its cursor");
        if (!ack_first_) {
            check(opens_.size() >= 2 && opens_[1].after_seq() == 1,
                  "Client did not reconnect from its unchanged processed cursor");
        }
        for (const auto& open : opens_) {
            check(open.client_id() == "test-client", "Client ID changed on reconnect");
        }
        check(sends_.size() >= ((gap || ack_first_) ? 1U : 2U), "Pending request was not retried");
        for (const auto& send : sends_) {
            check(send.message_id() == id && send.payload() == "mine", "Retry ID or payload changed");
        }
    }

private:
    static void deliver(grpc::ServerReaderWriter<v1::ServerEvent, v1::ClientEvent>* stream,
                        std::uint64_t sequence, const std::string& payload,
                        const std::string& id = {}) {
        v1::ServerEvent event;
        *event.mutable_message() = message(sequence, 1, sequence, payload).message();
        if (!id.empty()) {
            event.mutable_message()->set_client_id("test-client");
            event.mutable_message()->set_message_id(id);
        }
        stream->Write(event);
    }

    bool gap_;
    bool ack_first_;
    std::mutex mutex_;
    std::vector<v1::Open> opens_;
    std::vector<v1::Send> sends_;
    std::string failure_;
};

void exercise(bool gap, bool ack_first = false) {
    ScriptedOwner owner(gap, ack_first);
    grpc::ServerBuilder builder;
    accept_client_keepalive(builder);
    int port = 0;
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    builder.RegisterService(&owner);
    auto server = builder.BuildAndStart();
    check(server && port > 0, "Could not start scripted owner");
    std::ostringstream output;
    std::ostringstream diagnostics;
    {
        Client client({{"127.0.0.1:" + std::to_string(port)}, "general", "test-client"},
                      output, diagnostics);
        const auto id = client.send("mine");
        const auto delivered = client.wait_for_idle(15s);
        client.stop();
        check(delivered, "Client failed to deliver: " + diagnostics.str());
        owner.verify(id, gap);
        check(client.cursor() == (gap ? 4U : 1U), "Client cursor did not match processed delivery");
    }
    server->Shutdown();
    server->Wait();
    const auto text = output.str();
    check(text.find("[1]") != std::string::npos &&
              text.find("[1]", text.find("[1]") + 1) == std::string::npos,
          "Duplicate message was displayed");
    if (gap) {
        check(text.find("[2]") < text.find("[3]") && text.find("[3]") < text.find("[4]"),
              "Gap repair did not display contiguous ordered history");
    }
}

}

int main(int argc, char** argv) {
    const std::array<TestCase, 3> cases{{
        {"lost_ack", [] { exercise(false); }},
        {"gap_repair", [] { exercise(true); }},
        {"ack_before_delivery", [] { exercise(false, true); }},
    }};
    return run_tests(argc, argv, cases);
}
