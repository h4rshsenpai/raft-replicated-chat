#include "chat_history.h"
#include "chat_session.h"
#include "test_support.h"

#include <array>
#include <atomic>

namespace {

using namespace distchat;
using namespace distchat::test;
using namespace std;

void recovery_and_commit() {
    const array entries{noop(1, 1), message(2, 1, 1, "first"),
                             message(3, 1, 2, "second")};
    ChatHistory history;
    history.synchronize(entries, 0);
    check(history.last_sequence() == 0, "Recovery exposed unproven history");
    check(history.find("client-1", "message-1") == 2, "Inherited retry ID was lost");
    expect_throw<std::out_of_range>([&] { history.at_sequence(1, entries); });
    history.synchronize(entries, 2);
    check(history.last_sequence() == 1, "Uncommitted suffix became visible");
    check(history.at_sequence(1, entries).payload() == "first", "Replay index is incorrect");
    history.synchronize(entries, 3);
    check(history.at_sequence(2, entries).payload() == "second", "Commit skipped a message");
    expect_throw<std::runtime_error>([&] { history.synchronize(entries, 2); });
}

void suffix_replacement() {
    auto entries = std::array{message(1, 1, 1, "keep"), message(2, 1, 2, "old")};
    ChatHistory history;
    history.synchronize(entries, 1);
    entries[1] = message(2, 2, 2, "replacement");
    entries[1].mutable_message()->set_message_id("replacement-id");
    history.synchronize(entries, 1);
    check(!history.find("client-1", "message-2"), "Overwritten pending ID survived");
    check(history.find("client-1", "replacement-id") == 2, "Replacement retry ID is missing");
    history.synchronize(entries, 2);
    check(history.at_sequence(1, entries).payload() == "keep", "Committed prefix changed");
    check(history.at_sequence(2, entries).payload() == "replacement", "Repaired replay is incorrect");
}

void duplicate_log_ids() {
    auto entries = std::array{message(1, 1, 1, "first"), message(2, 1, 2, "duplicate")};
    entries[1].mutable_message()->set_message_id("message-1");
    ChatHistory history;
    expect_throw<std::runtime_error>([&] { history.synchronize(entries, 1); });
    entries[1].mutable_message()->set_client_id("another-client");
    history.synchronize(entries, 2);
    check(history.last_sequence() == 2, "IDs were incorrectly deduplicated across clients");
}

void backpressure() {
    ChatSession session("client");
    std::atomic<int> cancellations{0};
    session.attach_cancel([&] { ++cancellations; });
    v1::ServerEvent event;
    event.mutable_message()->set_payload("queued");
    for (std::size_t i = 0; i < ChatSession::capacity; ++i) {
        check(session.enqueue(event), "Session exhausted its queue too early");
    }
    check(!session.enqueue(event), "Full session queue accepted another message");
    check(session.closed() && cancellations == 1, "Slow session was not cancelled");
    check(session.status().error_code() == grpc::StatusCode::RESOURCE_EXHAUSTED,
          "Backpressure did not report its cause");
    check(!session.next(), "Aborted session exposed discarded queued messages");
    session.detach();
    session.abort({grpc::StatusCode::UNAVAILABLE, "stopping"});
    check(cancellations == 1, "Detached RPC context was accessed");
}

}

int main(int argc, char** argv) {
    const std::array<TestCase, 4> cases{{
        {"recovery_and_commit", recovery_and_commit},
        {"suffix_replacement", suffix_replacement},
        {"duplicate_log_ids", duplicate_log_ids},
        {"backpressure", backpressure},
    }};
    return run_tests(argc, argv, cases);
}
