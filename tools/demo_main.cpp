#include "batch_options.h"
#include "chat.grpc.pb.h"
#include "chat_limits.h"
#include "cli.h"
#include "log_verifier.h"
#include "harness.h"

#include <algorithm>
#include <fstream>
#include <iomanip>
#include <map>
#include <memory>
#include <sstream>

namespace {

using namespace distchat;
using namespace distchat::tools;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

std::int64_t timestamp() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count();
}

double milliseconds(std::int64_t ns) { return static_cast<double>(ns) / 1e6; }

struct Config {
    std::string server;
    std::filesystem::path output;
    std::size_t messages = 3000;
    std::size_t warmup = 100;
    std::size_t window = 32;
    std::size_t payload = 128;
    BatchOptions batching;
};

Config parse(int argc, char** argv) {
    Config result;
    for (int i = 1; i < argc; ++i) {
        const std::string_view flag(argv[i]);
        ensure(i + 1 < argc, "Missing option value");
        const std::string value(argv[++i]);
        if (flag == "--server") {
            result.server = value;
        } else if (flag == "--output") {
            result.output = value;
        } else {
            const auto number = unsigned_argument(value);
            if (flag == "--messages" && number >= 1 && number <= 100000) {
                result.messages = number;
            } else if (flag == "--warmup" && number <= 10000) {
                result.warmup = number;
            } else if (flag == "--window" && number >= 1 && number <= 32) {
                result.window = number;
            } else if (flag == "--payload-bytes" && number <= max_message_bytes) {
                result.payload = number;
            } else if (flag == "--batch-size" && number >= 1 && number <= 32) {
                result.batching.max_messages = number;
            } else if (flag == "--batch-wait-ms" && number <= 100) {
                result.batching.max_wait = std::chrono::milliseconds(number);
            } else {
                throw std::invalid_argument("Unknown or out-of-range option: " + std::string(flag));
            }
        }
    }
    ensure(!result.server.empty() && !result.output.empty(), "Supply --server executable and --output new-directory");
    result.batching.validate();
    return result;
}

struct Sample {
    v1::ChatMessage message;
    bool measured = false;
    std::int64_t sent = 0;
    std::int64_t ack = 0;
    std::int64_t delivered = 0;
    unsigned attempts = 0;
};

using Oracle = std::map<std::string, Sample>;

Sample& add(Oracle& oracle, const std::string& id, const std::string& payload, bool measured = false) {
    const auto sequence = oracle.size() + 1;
    const auto [it, inserted] = oracle.emplace(id, Sample{});
    ensure(inserted, "Demo generated a duplicate new-message ID");
    auto& sample = it->second;
    sample.measured = measured;
    sample.message.set_room_id("general");
    sample.message.set_client_id("demo");
    sample.message.set_message_id(id);
    sample.message.set_payload(payload);
    sample.message.set_room_seq(sequence);
    return sample;
}

class Probe : public ChatStream {
public:
    Probe(const std::string& address, Oracle& oracle, std::uint64_t cursor)
        : ChatStream(address, "general", "demo", cursor, 300s), oracle_(oracle), cursor(cursor) {}

    bool attempt(const std::string& id) {
        auto& sample = oracle_.at(id);
        if (sample.sent == 0) {
            sample.sent = timestamp();
        }
        ++sample.attempts;
        return write_send(id, sample.message.payload());
    }

    void send(const std::string& id) {
        ensure(attempt(id), "Demo could not write Send");
    }

    void next() {
        v1::ServerEvent event;
        ensure(read(event), "Demo stream ended before expected ACK/delivery");
        const auto now = timestamp();
        if (event.has_ack()) {
            auto& sample = oracle_.at(event.ack().message_id());
            ensure(event.ack().room_seq() == sample.message.room_seq(), "ACK changed original sequence");
            if (event.ack().message_id() != discard_ack && sample.ack == 0) {
                sample.ack = now;
            }
        } else if (event.has_message()) {
            const auto& message = event.message();
            auto& sample = oracle_.at(message.message_id());
            ensure(message.room_seq() == cursor + 1 &&
                       message.SerializeAsString() == sample.message.SerializeAsString(),
                   "Demo delivery duplicated, skipped or changed a message");
            ++cursor;
            if (sample.delivered == 0) {
                sample.delivered = now;
            }
        } else {
            throw std::runtime_error("Unexpected demo event: " + event.ShortDebugString());
        }
    }

    void await(const std::string& id) {
        const auto& sample = oracle_.at(id);
        while (sample.ack == 0 || cursor < sample.message.room_seq()) {
            next();
        }
    }
    void receive_to(std::uint64_t sequence) {
        while (cursor < sequence) {
            next();
        }
    }

private:
    Oracle& oracle_;
public:
    std::uint64_t cursor;
    std::string discard_ack;
};

std::map<std::string, std::string> fields(const std::string& line) {
    std::map<std::string, std::string> result;
    std::istringstream input(line);
    std::string field;
    while (input >> field) {
        const auto position = field.find('=');
        if (position != std::string::npos) {
            result.emplace(field.substr(0, position), field.substr(position + 1));
        }
    }
    return result;
}

std::ofstream output_file(const std::filesystem::path& path) {
    std::ofstream output(path);
    output.exceptions(std::ios::badbit | std::ios::failbit);
    return output;
}

double percentile(std::vector<double> values, std::size_t percent) {
    ensure(!values.empty(), "Cannot report percentiles without successful measured messages");
    std::sort(values.begin(), values.end());
    return values[(values.size() * percent + 99) / 100 - 1];
}

void run(const Config& config) {
    ensure(std::filesystem::create_directories(config.output), "Output directory must not already exist");
    LocalCluster cluster({config.server, config.output,
                          {"--room", "general", "--batch-size", std::to_string(config.batching.max_messages),
                           "--batch-wait-ms", std::to_string(config.batching.max_wait.count())},
                          true});
    for (std::size_t i = 0; i < cluster.ids.size(); ++i) {
        cluster.start(i);
    }
    cluster.converge(0);
    Oracle oracle;
    auto probe = std::make_unique<Probe>(cluster.addresses[cluster.owner()], oracle, 0);
    const auto workload = [&](const std::string& prefix, std::size_t count, bool measured) {
        for (std::size_t base = 0; base < count; base += config.window) {
            std::vector<std::string> pending;
            for (std::size_t i = base; i < std::min(count, base + config.window); ++i) {
                const auto id = prefix + std::to_string(i);
                add(oracle, id, std::string(config.payload, 'x'), measured);
                probe->send(id);
                pending.push_back(id);
            }
            for (const auto& id : pending) {
                probe->await(id);
            }
        }
    };
    workload("warm-", config.warmup, false);
    const auto began = timestamp();
    workload("measured-", config.messages, true);
    const auto ended = timestamp();
    std::cout << "Measured " << config.messages << " ACKed and delivered messages\n";

    add(oracle, "lost-ack", "retry-original-ID");
    probe->discard_ack = "lost-ack";
    probe->send("lost-ack");
    probe->receive_to(oracle.size());
    ensure(oracle.at("lost-ack").ack == 0, "Demo failed to discard ACK observation");
    auto cursor = probe->cursor;
    probe.reset();
    probe = std::make_unique<Probe>(cluster.addresses[cluster.owner()], oracle, cursor);
    probe->send("lost-ack");
    probe->await("lost-ack");
    std::cout << "Lost ACK retry kept original sequence " << cursor << '\n';

    probe.reset();
    {
        Probe other(cluster.addresses[cluster.owner()], oracle, cursor);
        for (const auto* id : {"offline-1", "offline-2"}) {
            add(oracle, id, "while-disconnected");
            other.send(id);
            other.await(id);
        }
    }
    probe = std::make_unique<Probe>(cluster.addresses[cluster.owner()], oracle, cursor);
    probe->receive_to(oracle.size());
    std::cout << "Reconnected from " << cursor << " and replayed exactly two messages\n";

    const auto failed = cluster.owner();
    cursor = probe->cursor;
    add(oracle, "recovery-probe", "send-during-owner-failure");
    const auto t0 = timestamp();
    cluster.processes[failed].stop();
    // A successful stream write still has an unknown outcome without its commit ACK.
    auto& recovery = oracle.at("recovery-probe");
    if (!probe->attempt("recovery-probe")) {
        std::cout << "Failure probe write was interrupted; retrying its original ID\n";
    }
    probe.reset();
    const auto replacement = cluster.owner();
    const auto winner = cluster.info(replacement);
    ensure(winner && winner->ready() && replacement != failed, "Owner did not fail over");
    probe = std::make_unique<Probe>(cluster.addresses[replacement], oracle, cursor);
    probe->send("recovery-probe");
    probe->await("recovery-probe");
    const auto t4 = recovery.ack;
    probe.reset();
    cluster.start(failed);
    const auto settled = cluster.converge(oracle.size());
    for (auto& process : cluster.processes) {
        const auto status = process.stop(SIGTERM);
        ensure(WIFEXITED(status) && WEXITSTATUS(status) == 0, "Demo server failed graceful shutdown");
    }

    std::vector<std::filesystem::path> paths;
    for (const auto& id : cluster.ids) {
        paths.push_back(config.output / id / "general.wal");
    }
    const auto verified = verify_logs(paths, "general", settled.commit_index());
    ensure(verified.messages.size() == oracle.size(), "Committed history differs from send/ACK count");
    for (const auto& message : verified.messages) {
        const auto& sample = oracle.at(message.message_id());
        ensure(sample.ack != 0 && sample.delivered != 0 &&
                   message.SerializeAsString() == sample.message.SerializeAsString(),
               "Committed log differs from independent sends and ACKs");
    }

    std::int64_t t1 = 0, t2 = 0, t3 = 0;
    std::size_t batches = 0, batched_messages = 0, largest = 0;
    auto transitions = output_file(config.output / "recovery-events.csv");
    transitions << "node,term,role,ready,monotonic_ns\n";
    for (const auto& id : cluster.ids) {
        std::ifstream input(config.output / (id + ".events"));
        ensure(input.good(), "Cannot read demo server event log");
        std::string line;
        while (std::getline(input, line)) {
            const auto event = fields(line);
            if (event.contains("event") && event.at("event") == "batch") {
                const auto count = unsigned_argument(event.at("entries"));
                ++batches;
                batched_messages += count;
                largest = std::max(largest, static_cast<std::size_t>(count));
                ensure(count <= config.batching.max_messages &&
                           unsigned_argument(event.at("reserved_bytes")) <= BatchOptions::max_bytes,
                       "Observed batch exceeded its configured count or byte bound");
            }
            if (!event.contains("monotonic_ns")) {
                continue;
            }
            const auto ns = static_cast<std::int64_t>(unsigned_argument(event.at("monotonic_ns")));
            if (ns < t0) {
                continue;
            }
            transitions << id << ',' << event.at("term") << ',' << event.at("role") << ','
                        << event.at("ready") << ',' << ns << '\n';
            if (id == cluster.ids[replacement] && unsigned_argument(event.at("term")) == winner->term()) {
                if (event.at("role") == "candidate" && t1 == 0) {
                    t1 = ns;
                } else if (event.at("role") == "leader" && event.at("ready") == "0" && t2 == 0) {
                    t2 = ns;
                } else if (event.at("role") == "leader" && event.at("ready") == "1" && t3 == 0) {
                    t3 = ns;
                }
            }
        }
    }
    ensure(t0 <= t1 && t1 <= t2 && t2 <= t3 && t3 <= t4,
           "Recovery phase timestamps are missing or inconsistent; inspect recovery-events.csv");
    ensure(largest > 0, "No durable message batches were observed");
    if (config.batching.max_messages > 1 && config.batching.max_wait.count() > 0 &&
        config.window > 1 && config.messages >= 32) {
        ensure(largest > 1, "Batched workload never persisted more than one message together");
    }
    std::vector<double> acks, deliveries;
    auto csv = output_file(config.output / "messages.csv");
    csv << "id,sequence,measured,payload_bytes,attempts,send_ns,ack_ns,delivery_ns,payload\n";
    for (const auto& [id, sample] : oracle) {
        csv << id << ',' << sample.message.room_seq() << ',' << sample.measured << ','
            << sample.message.payload().size() << ',' << sample.attempts << ',' << sample.sent << ','
            << sample.ack << ',' << sample.delivered << ',' << sample.message.payload() << '\n';
        if (sample.measured) {
            acks.push_back(milliseconds(sample.ack - sample.sent));
            deliveries.push_back(milliseconds(sample.delivered - sample.sent));
        }
    }
    std::ostringstream report;
    report << std::fixed << std::setprecision(3)
        << "messages=" << config.messages << " warmup=" << config.warmup << " window=" << config.window
        << " payload_bytes=" << config.payload << '\n'
        << "batch_size=" << config.batching.max_messages << " batch_wait_ms=" << config.batching.max_wait.count()
        << " batch_byte_cap=" << BatchOptions::max_bytes << '\n'
        << "successful=" << acks.size() << " workload_timeouts=0 workload_retries=0 workload_failures=0\n"
        << "ack_ms p50=" << percentile(acks, 50) << " p95=" << percentile(acks, 95)
        << " p99=" << percentile(acks, 99) << '\n'
        << "delivery_ms p50=" << percentile(deliveries, 50) << " p95=" << percentile(deliveries, 95)
        << " p99=" << percentile(deliveries, 99) << '\n'
        << "throughput_messages_per_second=" << static_cast<double>(config.messages) * 1e9 /
                                                          static_cast<double>(ended - began) << '\n'
        << "recovery_ms=" << milliseconds(t4 - t0)
        << " detection_ms=" << milliseconds(t1 - t0) << " election_ms=" << milliseconds(t2 - t1)
        << " activation_ms=" << milliseconds(t3 - t2) << " client_overhead_ms=" << milliseconds(t4 - t3) << '\n'
        << "t0_ns=" << t0 << " t1_ns=" << t1 << " t2_ns=" << t2 << " t3_ns=" << t3 << " t4_ns=" << t4 << '\n'
        << "proposal_batches_whole_run=" << batches << " proposed_messages_whole_run=" << batched_messages
        << " largest_batch=" << largest << '\n'
        << "verified_replicas=3 committed_index=" << settled.commit_index()
        << " verified_messages=" << verified.messages.size() << " suffixes_equal=" << verified.suffixes_equal << '\n'
        << "lost_ack_retransmissions=1 recovery_probe_attempts=" << recovery.attempts
        << " discovery_rpc_errors=" << cluster.discovery_errors << '\n'
        << "clock=Linux_shared_host_steady_clock phase_boundaries=post_transition_observations\n";
    auto summary = output_file(config.output / "summary.txt");
    summary << report.str();
    csv.flush();
    transitions.flush();
    summary.flush();
    std::cout << report.str() << "Results saved in " << config.output << '\n';
}

}

int main(int argc, char** argv) {
    if (argc == 2 && std::string_view(argv[1]) == "--help") {
        std::cout << "Usage: distchat_demo --server ./build/distchat_server --output new-directory\n"
                     "Options: --messages 3000 --warmup 100 --window 32 --payload-bytes 128\n"
                     "         --batch-size 32 --batch-wait-ms 5\n"
                     "Starts and stops only its own three local servers on temporary ports.\n";
        return 0;
    }
    try {
        run(parse(argc, argv));
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "Demo failed: " << error.what() << "\nResults may be incomplete; inspect the output logs.\n";
        return 1;
    }
}
