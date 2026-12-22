#pragma once

#include <algorithm>
#include <any>
#include <chrono>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <fstream>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <ruvia/blocking_pool.h>
#include <ruvia/context.h>
#include <ruvia/crypto.h>
#include <ruvia/db_query.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>
#include <ruvia/websocket.h>
#include <ruvia/worker_signal.h>
#include <ruvia/worker_timer.h>

#include "service/common/http.h"
#include "service/common/live_port.h"
#include "service/common/message_live.h"
#include "service/common/redis_scope.h"
#include "service/common/uuid.h"
#include "service/common/worker.h"
#include "service/middleware/auth.h"
#include "service/middleware/request_context.h"
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/edge_node/edge_node.error.h"
#include "service/modules/edge_node/edge_node.types.h"
#include "service/utils/log.h"
#include "service/utils/uuid.h"
#include "service/utils/worker_task.h"

namespace service::edge_node::debug {

// Retain verified claims, not the bearer credential. Each operation owns its
// check across I/O; reauthentication may replace this identity while it waits.
struct SessionIdentity final {
    const std::string connectionId;
    service::middleware::AccessTokenCheck principal{};
    std::uint64_t revision{};
};

// Event operations borrow the upgraded session only on its accepting Worker.
class EventContext final : public service::middleware::RequestContext {
  public:
    EventContext(ruvia::upgraded_context& connection, SessionIdentity& identity, const Request& request, ruvia::stop_token cancellation, ConnectionResources& resources, std::any& state)
        : RequestContext(connection, {}, std::move(cancellation)), connection(connection), identity(identity), request(request), resources(resources), state(state) {}

    ruvia::upgraded_context& connection;
    SessionIdentity& identity;
    const Request& request;
    ConnectionResources& resources;
    std::any& state;

    // Adds one connection resource's lifetime to this invocation's cancellation.
    // The group lives with this context, which outlives every operation of the
    // invocation that observes `stop`.
    void bindLifetime(const ruvia::stop_source& lifetime) {
        if (lifetimeStop_) {
            throw std::logic_error("edge debug event is already bound to a resource lifetime");
        }
        lifetimeStop_.emplace(std::initializer_list<ruvia::stop_token>{ stop, lifetime.token() });
        stop = lifetimeStop_->token();
    }

  private:
    std::optional<ruvia::stop_group> lifetimeStop_;
};

// Registry invoker of one typed event (member-function form for stateful handlers/tests).
template <typename Handlers, auto Handler, typename Body>
ruvia::task<EventResult> invokeEvent(void* handlers, EventContext& context) {
    if (!context.connection.worker().is_current()) {
        throw std::logic_error("event invoked outside its accepting worker");
    }
    if (context.stop.stop_requested()) {
        throw EventError(10002, "操作已取消");
    }
    auto parsed = ruvia::parse_json<Body>(context.request.data);
    if (!parsed.has_value()) {
        throw EventError(10001, "事件参数格式无效");
    }
    const auto body = std::move(parsed).value();
    co_return co_await (static_cast<Handlers*>(handlers)->*Handler)(context, body);
}

// Registry invoker of one typed event (static-function form for stateless services).
template <auto Handler, typename Body>
ruvia::task<EventResult> invokeStaticEvent(void*, EventContext& context) {
    if (!context.connection.worker().is_current()) {
        throw std::logic_error("event invoked outside its accepting worker");
    }
    if (context.stop.stop_requested()) {
        throw EventError(10002, "操作已取消");
    }
    auto parsed = ruvia::parse_json<Body>(context.request.data);
    if (!parsed.has_value()) {
        throw EventError(10001, "事件参数格式无效");
    }
    const auto body = std::move(parsed).value();
    co_return co_await Handler(context, body);
}

class TerminalSession final : public ConnectionResource {
  public:
    TerminalSession(std::string id, std::string owner, std::string node, std::string connection, unsigned columns, unsigned rows)
        : ConnectionResource(std::move(owner), "iot:edge:terminal"), id(std::move(id)), node(std::move(node)), connection(std::move(connection)), columns(columns), rows(rows) {}

    ruvia::task<void> close(EventContext& c) override;

    const std::string id;
    const std::string node;
    const std::string connection;
    unsigned columns;
    unsigned rows;
    std::uint64_t inputSequence{};
    bool writing{};
    std::weak_ptr<std::string> outputSubscription;
};

struct TerminalOutputCursor final {
    std::shared_ptr<std::string> subscription;
    std::int64_t sequence{};
    bool ready{};
    bool closed{};
};

class SerialSession final : public ConnectionResource {
  public:
    SerialSession(std::string id, std::string owner, std::string node, std::string connection)
        : ConnectionResource(std::move(owner), "iot:edge:terminal"), id(std::move(id)), node(std::move(node)), connection(std::move(connection)) {}

    ruvia::task<void> close(EventContext& c) override;

    const std::string id;
    const std::string node;
    const std::string connection;
};

} // namespace service::edge_node::debug

namespace service::edge_node {

// 请求独占的固件暂存文件。业务登记把完成的文件改名为最终文件；其余退出路径删除暂存字节。
class FirmwareUpload final {
    class StagedFileLock final {
      public:
        StagedFileLock(const std::filesystem::path& path, bool create);
        ~StagedFileLock();

        bool locked() const { return locked_; }

        StagedFileLock(const StagedFileLock&) = delete;
        StagedFileLock& operator=(const StagedFileLock&) = delete;

      private:
        struct Impl;
        void release() noexcept;

        std::filesystem::path path_;
        bool created_{};
        bool locked_{};
        std::unique_ptr<Impl> impl_;
    };

  public:
    static constexpr std::size_t kChunkBytes = 16U * 1024U;
    static constexpr std::uint64_t kMaxBytes = 128ULL * 1024ULL * 1024ULL;

    // 上传目录锁（跨线程、跨进程的内核文件锁）：上传在创建暂存文件并加文件锁期间持共享锁（阻塞等待），
    // 恢复扫描持排他锁（不等待，取不到即本轮未执行），避免扫描删除尚未加锁的新暂存文件。
    class DirectoryLock final {
      public:
        enum class Mode { SharedWait,
                          ExclusiveTry };

        DirectoryLock(const std::filesystem::path& directory, Mode mode);
        ~DirectoryLock();

        DirectoryLock(const DirectoryLock&) = delete;
        DirectoryLock& operator=(const DirectoryLock&) = delete;

        bool locked() const { return locked_; }

      private:
        struct Impl;
        void release() noexcept;

        bool locked_{};
        std::unique_ptr<Impl> impl_;
    };

    // 删除中断上传遗留的暂存文件；内核文件锁排除仍在写入的上传（含其他进程），异常退出后锁自动释放。
    // 目录排他锁被占用（并发上传正在创建或另一恢复进行中）时返回 nullopt，表示本轮未执行；重复执行幂等。
    static std::optional<std::size_t> recoverAbandoned(const std::filesystem::path& directory);

    FirmwareUpload(std::string id, std::filesystem::path directory, std::uint64_t size);
    ~FirmwareUpload();

    FirmwareUpload(const FirmwareUpload&) = delete;
    FirmwareUpload& operator=(const FirmwareUpload&) = delete;

    void appendBytes(std::string_view bytes);

    std::string finish();

    const std::string id;
    const std::filesystem::path path;
    const std::uint64_t size;
    std::uint64_t received{};

  private:
    ruvia::sha256 digest_;
    std::unique_ptr<StagedFileLock> fileLock_;
    std::ofstream output_;
    bool finished_{};
    std::string hash_;
};

class EdgeService final {
  public:
    static ruvia::task<std::string> dtuChannels(service::middleware::RequestContext& c, std::string_view nodeId);

    static ruvia::task<IoStateDto> ioState(service::middleware::RequestContext& c, std::string_view nodeId);

    static ruvia::task<TaskDto> controlIo(service::middleware::RequestContext& c, std::string_view nodeId, const IoControlBody& body);

    static ruvia::task<void> saveDtuChannel(service::middleware::RequestContext& c, std::string_view nodeId, const DtuChannelBody& body);

    static ruvia::task<void> deleteDtuChannel(service::middleware::RequestContext& c, std::string_view nodeId, std::string_view channelId);

    static ruvia::task<void> syncNode(service::middleware::RequestContext& c, std::string_view nodeId);

    static ruvia::task<void> reorderNodes(service::middleware::RequestContext& c, const ReorderNodesBody& body);

    static ruvia::task<ruvia::model_boxed_array<EdgeNodeDto>> inventory(service::middleware::RequestContext& c);

    // Inventory rows of `ids` that still exist (same row shape as inventory()).
    static ruvia::task<ruvia::model_boxed_array<EdgeNodeDto>> inventory(service::middleware::RequestContext& c, const service::message::live::ChangeSet::Ids& ids);

    // Node ids whose inventory row may differ after `changes`. nullopt: a change
    // is not entity-scoped and the whole inventory must be resent. `vpnNodes`
    // are nodes last shown with VPN routes; a removed peer is no longer found
    // through its network, so they are re-read on every VPN change.
    static ruvia::task<std::optional<service::message::live::ChangeSet::Ids>> changedNodeIds(
        service::middleware::RequestContext& c,
        const service::message::live::ChangeSet& changes,
        const service::message::live::ChangeSet::Ids& vpnNodes
    );

    // Edge nodes holding a VPN peer in one of `networks`.
    static ruvia::task<service::message::live::ChangeSet::Ids> networkNodes(
        service::middleware::RequestContext& c,
        const service::message::live::ChangeSet::Ids& networks
    );

    // VPN networks in which `nodeId` holds a peer.
    static ruvia::task<service::message::live::ChangeSet::Ids> nodeNetworks(
        service::middleware::RequestContext& c,
        std::string_view nodeId
    );

    static ruvia::task<std::string> vpnState(service::middleware::RequestContext& c, std::string_view nodeId);

    static ruvia::task<EdgePageDto> list(
        service::middleware::RequestContext& c,
        std::int64_t page,
        std::int64_t pageSize,
        std::optional<std::string_view> keyword,
        std::optional<std::string_view> status,
        std::optional<std::string_view> groupId
    );

    static ruvia::task<ruvia::model_boxed_array<EdgeGroupDto>> groups(service::middleware::RequestContext& c);

    static ruvia::task<void> createGroup(service::middleware::RequestContext& c, const EdgeGroupBody& body);

    static ruvia::task<void> updateGroup(service::middleware::RequestContext& c, std::string_view id, const EdgeGroupBody& body);

    static ruvia::task<void> removeGroup(service::middleware::RequestContext& c, std::string_view id);

    static ruvia::task<EdgeNodeDto> detail(service::middleware::RequestContext& c, std::string_view id);

    static ruvia::task<void> setEnrollment(service::middleware::RequestContext& c, std::string_view id, const EnrollmentBody& body);

    // 只删除仍处于待处理状态的注册申请；状态谓词与删除在同一语句内，防止并发批准后误删。
    template <typename Database>
    static auto pendingEnrollmentRemoval(Database&& database, std::string_view id) {
        auto removalBuilder = database.template repository<entities::EdgeNodeEntity>().delete_builder();
        removalBuilder.where(entities::EdgeNodeEntity::column<"id">() == id && entities::EdgeNodeEntity::column<"enrollment_status">() == "pending").returning({ entities::EdgeNodeEntity::column<"id">().select() });
        return removalBuilder;
    }

    static ruvia::task<void> removeEnrollment(service::middleware::RequestContext& c, std::string_view id);

    static ruvia::task<void> renameNode(service::middleware::RequestContext& c, std::string_view id, const NodeNameBody& body);

    static ruvia::task<void> setNodeGroup(service::middleware::RequestContext& c, std::string_view id, const NodeGroupBody& body);

    static ruvia::task<void> queueNetwork(service::middleware::RequestContext& c, std::string_view nodeId, const NetworkBody& body);

    static ruvia::task<void> validateFirmwareTarget(service::middleware::RequestContext& c, std::string_view nodeId);

    static ruvia::task<bool> reuseFirmware(service::middleware::RequestContext& c, std::string_view nodeId, const FirmwareReuseBody& body);

    static ruvia::task<std::filesystem::path> prepareFirmwareUpload(service::middleware::RequestContext& c, std::string_view nodeId);

    static ruvia::task<void> finishFirmwareUpload(
        service::middleware::RequestContext& c,
        std::string_view nodeId,
        const FirmwareUploadBody& body,
        const std::filesystem::path& uploadedPath,
        std::string_view hash,
        std::int64_t bytes
    );

    template <typename BodyReader, typename RecheckAuth>
    static ruvia::task<void> uploadFirmware(
        service::middleware::RequestContext& c,
        std::string_view nodeId,
        const FirmwareUploadBody& configuration,
        BodyReader& reader,
        RecheckAuth recheckAuth
    ) {
        const auto directory = co_await prepareFirmwareUpload(c, nodeId);
        const auto uploadId = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
        const auto expectedSize = static_cast<std::uint64_t>(configuration.get<"sizeBytes">());
        std::shared_ptr<FirmwareUpload> file;
        std::exception_ptr failure;
        try {
            file = (co_await ruvia::run_blocking_joined(
                        c.worker(),
                        [uploadId, directory, expectedSize]() {
                            return std::make_shared<FirmwareUpload>(uploadId, directory, expectedSize);
                        },
                        { .stop_token_ = c.stop_token() }
                    ))
                       .take_value();
            while (auto chunk = co_await reader.read()) {
                auto remaining = *chunk;
                while (!remaining.empty()) {
                    const auto bytes = remaining.first((std::min)(remaining.size(), FirmwareUpload::kChunkBytes));
                    std::string copy(reinterpret_cast<const char*>(bytes.data()), bytes.size());
                    try {
                        (co_await ruvia::run_blocking_joined(
                             c.worker(),
                             [file, data = std::move(copy)]() {
                                 file->appendBytes(data);
                             },
                             { .stop_token_ = c.stop_token() }
                         ))
                            .take_value();
                    } catch (const std::invalid_argument&) {
                        service::common::fail(17017, "固件内容超出声明大小", 400);
                    }
                    remaining = remaining.subspan(bytes.size());
                }
            }
            std::string hash;
            try {
                hash = (co_await ruvia::run_blocking_joined(
                            c.worker(),
                            [file]() {
                                return file->finish();
                            },
                            { .stop_token_ = c.stop_token() }
                        ))
                           .take_value();
            } catch (const std::invalid_argument&) {
                service::common::fail(17017, "固件上传尚未完成", 400);
            }
            co_await recheckAuth();
            co_await finishFirmwareUpload(c, nodeId, configuration, file->path, hash, static_cast<std::int64_t>(file->received));
        } catch (...) {
            failure = std::current_exception();
        }
        if (file) {
            try {
                (void)co_await ruvia::run_blocking_joined(
                    c.worker(),
                    [file = std::move(file)]() mutable {
                        file.reset();
                    }
                );
            } catch (...) {
                file.reset();
            }
        }
        if (failure) {
            std::rethrow_exception(failure);
        }
    }

    // 中断上传恢复：进程启动后由认领本进程实例恢复键（Redis SET NX）的 Service Worker 执行一次，
    // 其他 Worker 跳过。目录被并发上传或其他进程的恢复占用时本轮未执行：释放认领并稍后重新认领，
    // 保证恢复确实完成；恢复幂等，失败时释放认领并上报异常。
    template <typename Context>
    static ruvia::task<std::size_t> recoverFirmwareUploads(Context& context, const std::filesystem::path& directory) {
        const auto key = entities::firmwareUploadRecoveryKey(context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().instanceId);
        ruvia::redis_set_options claim;
        claim.condition_ = ruvia::redis_set_condition::if_absent;
        claim.expiration_ = ruvia::redis_set_expiration::expires_after(kUploadRecoveryClaimTtl);
        while (true) {
            const auto claimed = co_await redis(context).set(key, "1", claim);
            if (!claimed.applied()) {
                co_return 0;
            }
            std::optional<std::size_t> removed;
            std::exception_ptr failure;
            try {
                removed = (co_await ruvia::run_blocking_joined(
                               context.worker(),
                               [directory]() {
                                   return FirmwareUpload::recoverAbandoned(directory);
                               },
                               { .stop_token_ = context.stop_token() }
                           ))
                              .take_value();
            } catch (...) {
                failure = std::current_exception();
            }
            if (removed) {
                co_return *removed;
            }
            (void)co_await redis(context).del(key);
            if (failure) {
                std::rethrow_exception(failure);
            }
            LOG_INFO << "edge firmware upload directory busy, recovery retry scheduled: directory=" << directory.string();
            if (co_await ruvia::sleep_for(context.worker(), kUploadRecoveryRetry, context.stop_token()) != ruvia::sleep_status::elapsed) {
                co_return 0;
            }
        }
    }

    // Edge debug WebSocket events. The controller registers these handlers;
    // each runs on the Service Worker that accepted the connection.
    static ruvia::task<debug::EventResult> authenticateDebugConnection(debug::EventContext& c, const DebugAuthenticationBody& body);

    static ruvia::task<debug::EventResult> openSerial(debug::EventContext& c, const NodeSerialOpenInput& body);

    static ruvia::task<debug::EventResult> sendSerialCommand(debug::EventContext& c, const NodeSerialCommandInput& body);

    static ruvia::task<debug::EventResult> serialEvents(debug::EventContext& c, const NodeSerialSessionInput& body);

    static ruvia::task<debug::EventResult> closeSerial(debug::EventContext& c, const NodeSerialSessionInput& body);

    static ruvia::task<debug::EventResult> openTerminal(debug::EventContext& c, const TerminalOpenInput& body);

    static ruvia::task<debug::EventResult> terminalEvents(debug::EventContext& c, const TerminalSessionInput& body);

    static ruvia::task<debug::EventResult> writeTerminal(debug::EventContext& c, const TerminalWriteInput& body);

    static ruvia::task<debug::EventResult> resizeTerminal(debug::EventContext& c, const TerminalResizeInput& body);

    static ruvia::task<debug::EventResult> keepTerminalAlive(debug::EventContext& c, const TerminalSessionInput& body);

    static ruvia::task<debug::EventResult> acknowledgeTerminalOutput(debug::EventContext& c, const TerminalAckInput& body);

    static ruvia::task<debug::EventResult> closeTerminal(debug::EventContext& c, const TerminalSessionInput& body);

    static std::int64_t resolveLogsLimit(const LogsQuery& query) noexcept;

    static ruvia::task<LogsDto> logSnapshot(service::middleware::RequestContext& c, std::string_view nodeId, const LogsQuery& query);

    static ruvia::task<LogsDto> logs(service::middleware::RequestContext& c, std::string_view nodeId, const LogsQuery& query);

    static ruvia::task<ModbusGatewayBody> modbusGateway(service::middleware::RequestContext& c, std::string_view nodeId, const ModbusGatewayBody* settings = nullptr);

    static ruvia::task<void> reorderModbusGateway(service::middleware::RequestContext& c, std::string_view nodeId, const ModbusGatewayOrderBody& body);

    static ruvia::task<ModbusGatewayPointsDto> modbusGatewayPoints(service::middleware::RequestContext& c, std::string_view nodeId, const ModbusGatewayPointsQuery& query);

    static ruvia::task<void> setLogLevel(service::middleware::RequestContext& c, std::string_view nodeId, const LogLevelBody& body);

  private:
    // 恢复认领只需覆盖同一进程实例内各 Worker 的启动窗口；过期仅用于清理键。
    static constexpr std::chrono::milliseconds kUploadRecoveryClaimTtl = std::chrono::hours(24);
    // 上传目录锁被占用时重新认领恢复的间隔；共享锁只覆盖创建暂存文件的瞬间。
    static constexpr std::chrono::milliseconds kUploadRecoveryRetry{ 200 };
};

// One edge debug WebSocket on its accepting Service Worker: request
// multiplexing, authorization re-checks, resource cleanup and directed waits
// for the subscription topics its handlers return.
class DebugConnection final {
  public:
    DebugConnection(ruvia::upgraded_context& context, ruvia::websocket& socket, const debug::EventRegistry<debug::EventContext>& registry);

    ruvia::task<void> run();

  private:
    ruvia::task<void> close(ruvia::websocket_close_options options);

    ruvia::task<void> reply(std::string_view id, std::string_view data, ruvia::stop_token stop = {}, bool error = false);

    ruvia::task<void> reject(std::string_view id, std::int64_t code, std::string_view message, ruvia::stop_token stop = {});

    ruvia::task<void> accept(debug::Request request);

    ruvia::task<void> execute(std::shared_ptr<debug::Operation> operation);

    static std::string subscriptionTopic(const service::message::RedisChannelScope& scope, const debug::Request& request);

    ruvia::task<void> closeResources(std::string_view retainedOwner);

    ruvia::task<void> watchResourceAuthorization(
        service::utils::WorkerWake& confirmWake,
        const service::common::LivePort::Watcher& watcher
    );

    ruvia::upgraded_context& context_;
    ruvia::websocket& socket_;
    ruvia::worker_signal writeFinished_;
    service::utils::WorkerWake authWake_;
    ruvia::task_group tasks_;
    // Connection and task cancellation for handles derived from context_.
    const ruvia::stop_group stop_;
    const debug::EventRegistry<debug::EventContext>& registry_;
    debug::ConnectionResources resources_;
    debug::SessionIdentity identity_;
    std::unordered_map<std::string, std::shared_ptr<debug::Operation>> operations_;
    std::unordered_set<std::string> seen_;
    bool writing_{};
    bool closing_{};
};

} // namespace service::edge_node
