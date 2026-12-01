#include "cli.h"
#include "test_support.h"
#include "../tools/process.h"

#include <fstream>
#include <sstream>

namespace {

using namespace distchat;
using namespace distchat::test;
using namespace distchat::tools;
using namespace std::chrono_literals;

std::string read(const std::filesystem::path& path) {
    std::ifstream input(path);
    check(input.good(), "Cannot read demo output");
    return {(std::istreambuf_iterator<char>(input)), {}};
}

std::string field(const std::string& text, const std::string& name) {
    const auto start = text.find(name + "=");
    check(start != std::string::npos, "Missing demo result field: " + name);
    const auto begin = start + name.size() + 1;
    return text.substr(begin, text.find_first_of(" \n", begin) - begin);
}

}

int main(int argc, char** argv) {
    if (argc != 5) {
        std::cerr << "Usage: demo_test demo-executable server-executable verify-executable batched|unbatched\n";
        return 2;
    }
    try {
        const bool batched = std::string_view(argv[4]) == "batched";
        TempDirectory temporary;
        const auto output = temporary.path / "results";
        const auto log = temporary.path / "demo.log";
        Process demo;
        demo.start({argv[1], "--server", argv[2], "--output", output.string(),
                    "--messages", "64", "--warmup", "8", "--payload-bytes", "16384",
                    "--batch-size", batched ? "32" : "1", "--batch-wait-ms", batched ? "5" : "0"}, log);
        const auto status = demo.wait(120s);
        check(WIFEXITED(status) && WEXITSTATUS(status) == 0, "Demo failed:\n" + read(log));
        const auto summary = read(output / "summary.txt");
        check(field(summary, "successful") == "64" && field(summary, "verified_messages") == "76",
              "Demo did not measure and verify the full workload");
        const auto largest = unsigned_argument(field(summary, "largest_batch"));
        check(batched ? largest > 1 && largest < 32 : largest == 1,
              "Batch byte cap or unbatched behavior was not exercised");
        const auto csv = read(output / "messages.csv");
        std::istringstream rows(csv);
        std::string line;
        unsigned count = 0;
        while (std::getline(rows, line)) {
            ++count;
        }
        check(count == 77, "Demo CSV did not retain every original message");
        Process verifier;
        const auto verify_log = temporary.path / "verify.log";
        verifier.start({argv[3], "--room", "general", "--commit-index", field(summary, "committed_index"),
                        (output / "a" / "general.wal").string(), (output / "b" / "general.wal").string(),
                        (output / "c" / "general.wal").string()}, verify_log);
        const auto verified = verifier.wait(10s);
        check(WIFEXITED(verified) && WEXITSTATUS(verified) == 0 &&
                  read(verify_log).find("messages=76 checked_replicas=3") != std::string::npos,
              "Standalone verifier did not validate the demo checkpoint");
        Process duplicate;
        duplicate.start({argv[1], "--server", argv[2], "--output", output.string()}, log);
        const auto rejected = duplicate.wait(5s);
        check(WIFEXITED(rejected) && WEXITSTATUS(rejected) == 1,
              "Demo reused an existing output directory");
        check(read(output / "summary.txt") == summary, "Rejected demo overwrote existing results");
        std::cout << "Measured demo, recovery timeline, oracle and verifier passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "Demo test failed: " << error.what() << '\n';
        return 1;
    }
}
