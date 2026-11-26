#include "local_stubs.hpp"
#include "room_engine.hpp"

#include <cassert>
#include <filesystem>
#include <iostream>
#include <set>
#include <thread>
#include <vector>

namespace fs = std::filesystem;

int main() {
    const std::string test_dir = "/tmp/distchat_unit_test_logs";
    fs::remove_all(test_dir);

    {
        auto log_store = std::make_shared<distchat::FileLogStore>(test_dir);
        auto consensus = std::make_shared<distchat::SingleOwnerConsensusStub>(
            "server-1", log_store);
        distchat::RoomEngine engine(log_store, consensus, /*drop_ack_every=*/3);

        // 1. Per-room independent sequence counters ("general #1" and "spam #1")
        std::vector<distchat::LogRecord> general_deliveries;
        auto tok_g = engine.subscribe_and_catchup(
            "general", "alice", 0,
            [&](const distchat::LogRecord& r) { general_deliveries.push_back(r); });

        auto r1 = engine.handle_send("general", "alice", "m-1", "hello general");
        auto r2 = engine.handle_send("spam", "bob", "m-2", "hello spam");
        assert(r1.status == distchat::SendResult::Status::COMMITTED && r1.seq == 1);
        assert(r2.status == distchat::SendResult::Status::COMMITTED && r2.seq == 1);
        assert(general_deliveries.size() == 1);
        assert(!r1.ack_dropped_simulated && !r2.ack_dropped_simulated);

        // 2. Simulated ACK drop on 3rd send + idempotent retry with same msg_id
        auto r3 = engine.handle_send("general", "alice", "m-3", "needs retry");
        assert(r3.status == distchat::SendResult::Status::COMMITTED && r3.seq == 2);
        assert(r3.ack_dropped_simulated == true); // 3rd ACK dropped

        auto r3_retry = engine.handle_send("general", "alice", "m-3", "needs retry");
        assert(r3_retry.status == distchat::SendResult::Status::DUPLICATE);
        assert(r3_retry.seq == 2); // Same seq returned
        assert(general_deliveries.size() == 2); // NOT delivered twice!

        // 3. Disconnection & last_seq catch-up without gaps
        std::vector<distchat::LogRecord> bob_catchup;
        auto tok_b = engine.subscribe_and_catchup(
            "general", "bob", /*last_seq=*/1,
            [&](const distchat::LogRecord& r) { bob_catchup.push_back(r); });
        assert(bob_catchup.size() == 1);
        assert(bob_catchup[0].seq == 2 && bob_catchup[0].msg_id == "m-3");

        engine.unsubscribe("general", tok_g);
        engine.unsubscribe("general", tok_b);
    }

    // 4. Persistence across simulated restart (reload FileLogStore from disk)
    {
        auto log_store = std::make_shared<distchat::FileLogStore>(test_dir);
        auto consensus = std::make_shared<distchat::SingleOwnerConsensusStub>(
            "server-1", log_store);
        distchat::RoomEngine engine(log_store, consensus);

        assert(engine.peek_next_seq("general") == 3);
        assert(engine.peek_next_seq("spam") == 2);

        // Concurrent sends from 4 threads into "general"
        std::vector<std::thread> threads;
        for (int t = 0; t < 4; ++t) {
            threads.emplace_back([&, t]() {
                for (int k = 0; k < 25; ++k) {
                    std::string mid = "t" + std::to_string(t) + "-" + std::to_string(k);
                    auto res = engine.handle_send("general", "user-" + std::to_string(t), mid, "msg");
                    assert(res.status == distchat::SendResult::Status::COMMITTED);
                }
            });
        }
        for (auto& th : threads) th.join();

        auto all = log_store->read_after_seq("general", 0);
        assert(all.size() == 102); // 2 prior + 100 concurrent
        std::set<uint64_t> seqs;
        for (size_t i = 0; i < all.size(); ++i) {
            assert(all[i].seq == i + 1); // Strictly contiguous 1..102
            seqs.insert(all[i].seq);
        }
        assert(seqs.size() == 102);
    }

    fs::remove_all(test_dir);
    std::cout << "ALL ROOM ENGINE UNIT TESTS PASSED!\n";
    return 0;
}
