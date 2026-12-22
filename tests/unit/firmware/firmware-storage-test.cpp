#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include <ruvia/worker_pool.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/edge/edge.message.h"
#include "service/common/types/uuid.h"
#include "service/features/edge/gateway/gateway.processor.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"

#include "tests/fixtures/database/database.fixture.h"

namespace {

using service::edge::gateway::GatewayProcessor;

void require(bool condition, std::string_view message) {
    if (!condition) {
        throw std::runtime_error(std::string(message));
    }
}

template <typename Result>
Result runTask(ruvia::task<Result> task) {
    ruvia::worker_pool pool({ .loop_count_ = 1 });
    pool.start();
    auto completion = pool.loop(0).submit(std::move(task)).take_value();
    if constexpr (std::is_void_v<Result>) {
        std::move(completion).take_value();
        pool.request_stop();
        pool.join();
    } else {
        auto result = std::move(completion).take_value();
        pool.request_stop();
        pool.join();
        return result;
    }
}

std::string compileSql(const ruvia::db_query& query) {
    return query.compile(ruvia::db_driver::postgresql, ruvia::db_parameter_mode::literal).take_sql();
}

std::string lowered(std::string text) {
    std::transform(text.begin(), text.end(), text.begin(), [](unsigned char character) {
        return static_cast<char>(std::tolower(character));
    });
    return text;
}

using service::edge::persistence::FirmwareCleanupSchedule;
using service::edge_node::entities::EdgeFirmwareEntity;

struct FakeState {
    bool claimGranted = true;
    std::vector<std::pair<std::int32_t, std::int32_t>> claimLocks;
    std::vector<EdgeFirmwareEntity> expired;
    std::vector<std::string> references;
    std::vector<FirmwareCleanupSchedule> schedule;
    std::vector<std::string> removals;
    std::size_t transactions{};
    std::size_t commits{};
    std::vector<std::filesystem::path> watchedAtCommit;
    std::vector<bool> watchedExistedAtCommit;
};

// 文件与事务顺序的单元测试替换 ORM 结果边界；SQL 形状另用真实 Builder 编译验证。
struct FakeFirmwareQuery {
    std::shared_ptr<FakeState> state;
    std::size_t projection{};
    bool removing{};
    std::string removal;

    FakeFirmwareQuery& select(std::initializer_list<ruvia::db_selection> fields) {
        projection = fields.size();
        return *this;
    }

    FakeFirmwareQuery& where(const ruvia::db_predicate& predicate) {
        if (removing) {
            ruvia::db_query query;
            using Firmware = service::edge_node::entities::EdgeFirmwareEntity;
            query.delete_from(Firmware::table_name()).where(predicate.expression(query, Firmware::table_name(), {}));
            removal = compileSql(query);
        }
        return *this;
    }

    FakeFirmwareQuery& and_where(const ruvia::db_predicate&) { return *this; }

    FakeFirmwareQuery& order_by(const ruvia::db_order_term&) { return *this; }

    FakeFirmwareQuery& group_by(std::initializer_list<ruvia::db_expr>) { return *this; }

    template <typename Entity>
    FakeFirmwareQuery& join(ruvia::db_join_type, std::string_view, const ruvia::db_predicate&) { return *this; }

    template <typename Value>
    ruvia::task<std::span<const Value>> get_scalars() const {
        static_assert(std::is_same_v<Value, std::string>);
        require(projection == 1, "unexpected firmware reference projection");
        co_return std::span<const Value>(state->references);
    }

    template <typename Row>
    ruvia::task<std::span<const Row>> get_many() const {
        if constexpr (std::is_same_v<Row, EdgeFirmwareEntity>) {
            require(projection == 2, "unexpected expired firmware projection");
            co_return std::span<const Row>(state->expired);
        } else {
            static_assert(std::is_same_v<Row, FirmwareCleanupSchedule>);
            require(projection == 3, "unexpected cleanup schedule projection");
            co_return std::span<const Row>(state->schedule);
        }
    }

    ruvia::task<std::uint64_t> execute() const {
        require(removing && !removal.empty(), "firmware removal has no predicate");
        state->removals.push_back(removal);
        co_return 1;
    }
};

struct FakeFirmwareRepository {
    std::shared_ptr<FakeState> state;

    FakeFirmwareQuery query_builder(std::string_view = {}) { return { state }; }

    FakeFirmwareQuery delete_builder() { return { state, 0, true }; }
};

struct FakeTransaction {
    std::shared_ptr<FakeState> state;

    bool active = true;

    ruvia::task<void> rollback() {
        active = false;
        co_return;
    }

    template <typename Entity>
    FakeFirmwareRepository repository() {
        static_assert(std::is_same_v<Entity, service::edge_node::entities::EdgeFirmwareEntity>);
        return { state };
    }
};

struct FakePgTransaction {
    FakeTransaction& transaction;

    ruvia::task<bool> try_advisory_lock(std::int32_t classId, std::int32_t objectId) const {
        transaction.state->claimLocks.emplace_back(classId, objectId);
        co_return transaction.state->claimGranted;
    }
};

struct FakeDb {
    std::shared_ptr<FakeState> state;

    template <typename Callback>
    std::invoke_result_t<Callback&, FakeTransaction&> in_transaction(Callback callback) {
        ++state->transactions;
        FakeTransaction transaction{ state };
        auto result = co_await callback(transaction);
        if (transaction.active) {
            ++state->commits;
            for (const auto& path : state->watchedAtCommit) {
                state->watchedExistedAtCommit.push_back(std::filesystem::exists(path));
            }
        }
        co_return result;
    }

    template <typename Entity>
    FakeFirmwareRepository repository() {
        static_assert(std::is_same_v<Entity, service::edge_node::entities::EdgeFirmwareEntity>);
        return { state };
    }
};

struct FakeContext {
    std::shared_ptr<FakeState> state = std::make_shared<FakeState>();

    friend FakeDb db(const FakeContext& context) { return FakeDb{ context.state }; }
};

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

void testCleanupQueries() {
    const auto expired = lowered(test::compileDatabaseStatement([](auto& database) {
                                     return GatewayProcessor::expiredFirmwareQuery(database);
                                 }).sql);
    require(expired.find("not") != std::string::npos && expired.find("exists") != std::string::npos, "expired firmware ignores referencing tasks");
    require(expired.find("limit") == std::string::npos, "unowned records must not starve the per-run removal batch");
    const auto schedule = lowered(test::compileDatabaseStatement([](auto& database) {
                                      return GatewayProcessor::firmwareCleanupScheduleQuery(database);
                                  }).sql);
    require(schedule.find("left join") != std::string::npos, "records without firmware tasks are not scheduled");
    require(schedule.find("filter") != std::string::npos, "unfinished firmware tasks do not suppress the record deadline");
    // Ruvia quotes function names: "max"(...), "now"().
    require(schedule.find("greatest(") != std::string::npos && schedule.find("\"max\"(") != std::string::npos, "record deadline is not the later of upload and last task use plus retention");
    require(schedule.find("\"ceil\"(") != std::string::npos && schedule.find("\"now\"()") != std::string::npos, "record deadline is not relative to the database clock");
}

void testLostClaimDoesNothing() {
    FirmwareDirectory directory;
    FakeContext context;
    context.state->claimGranted = false;
    std::string id;
    const auto path = directory.managed(id);
    FirmwareDirectory::write(path, kExpired);
    context.state->expired.emplace_back().set<"id">(id).set<"storage_path">(path.string());
    const auto result = runTask(GatewayProcessor::cleanupFirmwares<FakeContext, FakePgTransaction>(context, directory.path()));
    require(!result.claimed && result.removedRecords == 0 && result.removedFiles == 0, "cleanup ran without the claim");
    require(
        context.state->claimLocks == std::vector<std::pair<std::int32_t, std::int32_t>>{ { service::message::lock::kFirmwareStorageClass, service::message::lock::kFirmwareStorageObject } },
        "cleanup claim does not use the firmware storage lock identity"
    );
    require(context.state->removals.empty() && context.state->commits == 0 && context.state->transactions == 1, "lost claim still touched the database");
    require(std::filesystem::exists(path), "lost claim removed a firmware file");
}

void testClaimedCleanup() {
    FirmwareDirectory directory;
    FakeContext context;
    auto& state = *context.state;
    std::string expiredId;
    const auto expiredPath = directory.managed(expiredId);
    FirmwareDirectory::write(expiredPath, kExpired);
    service::common::UuidV7State outsideUuidState;
    state.expired.emplace_back().set<"id">(service::infra::nextUuidV7(outsideUuidState)).set<"storage_path">("/outside/firmware/directory.bin");
    state.expired.emplace_back().set<"id">(expiredId).set<"storage_path">(expiredPath.string());
    std::string ignored;
    const auto orphan = directory.managed(ignored);
    const auto freshOrphan = directory.managed(ignored);
    const auto referenced = directory.managed(ignored);
    const auto unrelated = directory.path() / "retain.bin";
    const auto uploading = directory.path() / (ignored + ".upload");
    FirmwareDirectory::write(orphan, kExpired);
    FirmwareDirectory::write(freshOrphan, kRecent);
    FirmwareDirectory::write(referenced, kExpired);
    FirmwareDirectory::write(unrelated, kExpired);
    FirmwareDirectory::write(uploading, kExpired);
    state.references.push_back(referenced.string());
    state.watchedAtCommit.push_back(expiredPath);

    const auto result = runTask(GatewayProcessor::cleanupFirmwares<FakeContext, FakePgTransaction>(context, directory.path()));
    require(result.claimed && result.removedRecords == 1 && result.removedFiles == 1, "claimed cleanup counts changed");
    require(state.removals.size() == 1 && state.removals.front().find(expiredId) != std::string::npos, "only the owned expired record may be deleted");
    require(state.commits == 2 && state.transactions == 2, "record and orphan phases must each commit their own claim");
    require(!state.watchedExistedAtCommit.empty() && state.watchedExistedAtCommit.front(), "firmware file was removed before its record deletion committed");
    require(!std::filesystem::exists(expiredPath) && !std::filesystem::exists(orphan), "expired record file or old orphan was kept");
    for (const auto& kept : { freshOrphan, referenced, unrelated, uploading }) {
        require(std::filesystem::exists(kept), "protected firmware file was removed: " + kept.string());
    }
}

void testRemovalBatch() {
    FirmwareDirectory directory;
    FakeContext context;
    for (std::size_t index = 0; index <= service::edge::gateway::kFirmwareCleanupBatch; ++index) {
        std::string id;
        const auto path = directory.managed(id);
        context.state->expired.emplace_back().set<"id">(id).set<"storage_path">(path.string());
    }
    const auto result = runTask(GatewayProcessor::cleanupFirmwares<FakeContext, FakePgTransaction>(context, directory.path()));
    require(result.removedRecords == service::edge::gateway::kFirmwareCleanupBatch && context.state->removals.size() == service::edge::gateway::kFirmwareCleanupBatch, "one cleanup run exceeded its record batch");
}

void testNextDeadline() {
    FirmwareDirectory directory;
    FakeContext context;
    auto& state = *context.state;
    require(!runTask(GatewayProcessor::nextFirmwareCleanupDelay(context, directory.path())).has_value(), "idle storage produced a cleanup deadline");

    std::string id;
    const auto collectable = directory.managed(id);
    const auto active = directory.managed(id);
    FirmwareDirectory::write(collectable, kExpired);
    FirmwareDirectory::write(active, kExpired);
    state.schedule.emplace_back().set<"storage_path">(collectable.string()).set<"active_tasks">(0).set<"delay_ms">(5000);
    state.schedule.emplace_back().set<"storage_path">(active.string()).set<"active_tasks">(1).set<"delay_ms">(-100);
    state.schedule.emplace_back().set<"storage_path">("/outside/firmware/directory.bin").set<"active_tasks">(0).set<"delay_ms">(-10);
    auto delay = runTask(GatewayProcessor::nextFirmwareCleanupDelay(context, directory.path()));
    require(delay && *delay == std::chrono::milliseconds(5000), "record deadline ignored task activity, ownership or ordering");

    const auto recentOrphan = directory.managed(id);
    FirmwareDirectory::write(recentOrphan, kRecent);
    FirmwareDirectory::write(directory.path() / "retain.bin", kExpired);
    delay = runTask(GatewayProcessor::nextFirmwareCleanupDelay(context, directory.path()));
    require(delay && *delay == std::chrono::milliseconds(5000), "recent orphan or unowned file advanced the deadline");

    state.schedule.front().set<"delay_ms">(7200000);
    delay = runTask(GatewayProcessor::nextFirmwareCleanupDelay(context, directory.path()));
    require(delay && *delay > std::chrono::minutes(29) && *delay <= std::chrono::minutes(30), "orphan deadline is not its modification time plus retention");

    const auto expiredOrphan = directory.managed(id);
    FirmwareDirectory::write(expiredOrphan, kExpired);
    delay = runTask(GatewayProcessor::nextFirmwareCleanupDelay(context, directory.path()));
    require(delay && *delay == std::chrono::milliseconds::zero(), "overdue orphan is not due immediately");
}

// The projector records a terminal firmware task on its Worker's signal; the
// request must survive until the driver consumes it, whether or not the driver
// was bound (sleeping) when it arrived.
void testCleanupSignal() {
    service::edge::gateway::FirmwareCleanupSignal signal;
    signal.request();
    require(signal.pending(), "request before the driver binds was dropped");
    int wakes = 0;
    signal.bind([&wakes] {
        ++wakes;
    });
    require(signal.consume() && !signal.pending() && !signal.consume(), "request was not consumed exactly once");
    signal.request();
    signal.request();
    require(wakes == 2 && signal.consume() && !signal.consume(), "bound driver was not woken or requests did not coalesce");
    signal.bind({});
    signal.request();
    require(wakes == 2 && signal.pending(), "unbound driver was woken or the request was lost");
}

} // namespace

int main() {
    try {
        testFirmwareChunks();
        testOwnedFileNames();
        testCleanupQueries();
        testLostClaimDoesNothing();
        testClaimedCleanup();
        testRemovalBatch();
        testNextDeadline();
        testCleanupSignal();
        std::cout << "Firmware chunks, cleanup claim, deletion order, batch, deadline and wakeup passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
