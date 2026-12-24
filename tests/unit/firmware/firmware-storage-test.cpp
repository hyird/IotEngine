#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

#include <ruvia/event_loop_ref.h>
#include <ruvia/stop_token.h>
#include <ruvia/worker_pool.h>

#include "service/common/types/uuid.h"
#include "service/features/edge/gateway/gateway.processor.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/infra/worker/work_signal.h"

namespace {

using service::edge::gateway::FirmwareCleanup;
using service::edge::gateway::GatewayProcessor;

void require(bool condition, std::string_view message) {
    if (!condition) {
        throw std::runtime_error(std::string(message));
    }
}

class FirmwareDirectory final {
  public:
    FirmwareDirectory()
        : path_(std::filesystem::absolute(std::filesystem::temp_directory_path() / ("iot-engine-firmware-storage-" + service::infra::nextUuidV7(uuidState_))).lexically_normal()) {
        std::filesystem::create_directories(path_);
    }

    ~FirmwareDirectory() {
        std::error_code ignored;
        std::filesystem::remove_all(path_, ignored);
    }

    FirmwareDirectory(const FirmwareDirectory&) = delete;
    FirmwareDirectory& operator=(const FirmwareDirectory&) = delete;

    [[nodiscard]] const std::filesystem::path& path() const noexcept { return path_; }

    std::filesystem::path managed(std::string& id) {
        id = service::infra::nextUuidV7(uuidState_);
        return path_ / (id + ".bin");
    }

    static void write(const std::filesystem::path& file, std::chrono::seconds age) {
        {
            std::ofstream output(file, std::ios::binary);
            output << "fixture";
        }
        std::filesystem::last_write_time(file, std::filesystem::file_time_type::clock::now() - age);
    }

  private:
    service::common::UuidV7State uuidState_;
    std::filesystem::path path_;
};

constexpr auto kExpired = std::chrono::seconds(2 * 3600);
constexpr auto kRecent = std::chrono::seconds(30 * 60);

void testFirmwareChunks() {
    FirmwareDirectory directory;
    const auto path = directory.path() / "image.bin";
    const std::string image(service::edge::gateway::kFirmwareChunkSize + 17, 'x');
    {
        std::ofstream output(path, std::ios::binary);
        output.write(image.data(), static_cast<std::streamsize>(image.size()));
    }
    const auto first = GatewayProcessor::readFirmwareChunk(path, image.size(), 0);
    require(first.error.empty() && !first.eof && first.data.size() == service::edge::gateway::kFirmwareChunkSize, "first firmware WS chunk is invalid");
    const auto last = GatewayProcessor::readFirmwareChunk(path, image.size(), service::edge::gateway::kFirmwareChunkSize);
    require(last.error.empty() && last.eof && last.data == std::string(17, 'x'), "last firmware WS chunk is invalid");
    require(!GatewayProcessor::readFirmwareChunk(path, image.size(), image.size()).error.empty(), "out-of-range firmware WS chunk was accepted");
    require(!GatewayProcessor::readFirmwareChunk(path, image.size() + 1, 0).error.empty(), "firmware storage size drift was accepted");
}

void testOwnedFileNames() {
    FirmwareDirectory directory;
    std::string id;
    const auto owned = directory.managed(id);
    require(GatewayProcessor::managedFirmwareFile(owned, directory.path()), "owned firmware file was not recognized");
    require(!GatewayProcessor::managedFirmwareFile(directory.path() / (id + ".upload"), directory.path()), "in-progress upload is treated as owned firmware");
    require(!GatewayProcessor::managedFirmwareFile(directory.path() / "retain.bin", directory.path()), "non-UUID file is treated as owned firmware");
    require(!GatewayProcessor::managedFirmwareFile(directory.path() / "nested" / (id + ".bin"), directory.path()), "nested file is treated as owned firmware");
}

void testCleanupFiles() {
    FirmwareDirectory directory;
    std::string id;
    const auto expired = directory.managed(id);
    const auto shared = directory.managed(id);
    const auto orphan = directory.managed(id);
    const auto unrelated = directory.path() / "retain.bin";
    const auto uploading = directory.path() / (id + ".upload");
    for (const auto& file : { expired, shared, orphan, unrelated, uploading }) {
        FirmwareDirectory::write(file, kExpired);
    }
    FirmwareCleanup cleanup(directory.path());
    require(!cleanup.expire("/outside/firmware/directory.bin", false, kExpired), "selected foreign firmware");
    require(cleanup.expire(expired.string(), false, kExpired), "missed expired record");
    require(cleanup.expire(shared.string(), false, kExpired), "missed expired shared record");
    require(!cleanup.expire(shared.string(), true, kExpired), "selected active firmware");
    require(std::filesystem::exists(expired), "selecting records removed an uncommitted file");
    require(!cleanup.sweep(), "idle storage scheduled another scan");
    require(!std::filesystem::exists(expired) && !std::filesystem::exists(orphan), "expired file or old orphan was kept");
    for (const auto& kept : { shared, unrelated, uploading }) {
        require(std::filesystem::exists(kept), "protected firmware file was removed: " + kept.string());
    }
}

void testRemovalBatch() {
    FirmwareDirectory directory;
    FirmwareCleanup cleanup(directory.path());
    std::string id;
    for (std::size_t index = 0; index < service::edge::gateway::kFirmwareCleanupBatch; ++index) {
        const auto path = directory.managed(id);
        FirmwareDirectory::write(path, kExpired);
        require(cleanup.expire(path.string(), false, kExpired), "cleanup batch ended prematurely");
    }
    const auto extra = directory.managed(id);
    FirmwareDirectory::write(extra, kExpired);
    require(!cleanup.expire(extra.string(), false, kExpired), "oversized record batch");
    require(cleanup.sweep() == std::chrono::milliseconds::zero(), "another due batch was stranded");
    require(std::filesystem::exists(extra), "deferred record lost its file");
    std::size_t remaining = 0;
    for (const auto& entry : std::filesystem::directory_iterator(directory.path())) {
        if (entry.is_regular_file()) {
            ++remaining;
        }
    }
    require(remaining == 1, "committed batch left expired files behind");
}

void testNextDeadline() {
    using namespace std::chrono_literals;
    FirmwareDirectory directory;
    require(!FirmwareCleanup(directory.path()).sweep(), "empty storage produced a deadline");
    std::string id;
    const auto image = directory.managed(id);
    const auto orphan = directory.managed(id);
    FirmwareDirectory::write(image, kExpired);
    FirmwareDirectory::write(orphan, kRecent);

    FirmwareCleanup soon(directory.path());
    require(!soon.expire(image.string(), false, 1h - 5s), "selected recent firmware");
    require(soon.sweep() == 5s, "record deadline ignored the latest task");
    require(std::filesystem::exists(image) && std::filesystem::exists(orphan), "recent record or orphan removed early");

    FirmwareCleanup later(directory.path());
    require(!later.expire(image.string(), true, kExpired), "active task had a deadline");
    const auto delay = later.sweep();
    require(delay && *delay > 29min && *delay <= 30min, "orphan deadline is not its modification time plus retention");
}

void testCleanupSignal() {
    using namespace std::chrono_literals;
    ruvia::worker_pool pool({ .loop_count_ = 2 });
    pool.start();
    const auto owner = pool.loop(0);
    const auto peer = pool.loop(1);
    using Clock = std::chrono::steady_clock;
    using Signal = service::infra::WorkSignal;
    Signal signal(true);
    ruvia::stop_source stop;
    std::optional<Signal::Waiter> first, second;
    auto recover = [&]() -> ruvia::task<bool> {
        first.emplace(signal, owner.worker());
        co_return first->tryTake();
    };
    auto request = [&]() -> ruvia::task<bool> {
        second.emplace(signal, peer.worker());
        signal.request();
        signal.request();
        co_return second->tryTake();
    };
    require(owner.submit(recover()).take_value().take_value(), "startup cleanup was lost");
    require(!peer.submit(request()).take_value().take_value(), "a new upload overlapped startup recovery");
    auto handoff = peer.submit(second->next(stop.token())).take_value();
    auto previous = owner.submit(first->next(stop.token(), Clock::now() + 80ms)).take_value();
    const bool handedOff = handoff.wait_for(2s);
    bool expired = false;
    bool duplicated = false;
    if (handedOff && std::move(handoff).take_value()) {
        // A new scan replaces the old Worker's earlier expiry. The burst must
        // not start another scan before the replacement deadline.
        const auto due = Clock::now() + 160ms;
        auto next = peer.submit(second->next(stop.token(), due)).take_value();
        if (next.wait_for(2s)) {
            expired = std::move(next).take_value() && Clock::now() >= due;
        } else {
            stop.request_stop();
            next.wait();
        }
        duplicated = previous.ready();
    }
    stop.request_stop();
    if (!handedOff) {
        handoff.wait();
    }
    auto retire = [](std::optional<Signal::Waiter>& waiter) -> ruvia::task<void> {
        waiter.reset();
        co_return;
    };
    previous.wait();
    owner.submit(retire(first)).take_value().take_value();
    peer.submit(retire(second)).take_value().take_value();
    pool.request_stop();
    pool.join();
    require(handedOff && expired, "upload burst was lost, duplicated or failed to arm the next cleanup");
    require(!duplicated && !std::move(previous).take_value(), "a stale cleanup timer or cancellation ran a duplicate scan");
}

} // namespace

int main() {
    try {
        testFirmwareChunks();
        testOwnedFileNames();
        testCleanupFiles();
        testRemovalBatch();
        testNextDeadline();
        testCleanupSignal();
        std::cout << "Firmware chunks, retention, batch, deadline and worker wakeup passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
