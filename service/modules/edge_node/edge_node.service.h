#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/blocking_pool.h>
#include <ruvia/db_query.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/worker_timer.h>

#include "service/common/http/http.h"
#include "service/common/live/live.message.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/middleware/request_context.h"
#include "service/modules/edge_node/debug/debug.service.h"
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/edge_node/edge_node.error.h"
#include "service/modules/edge_node/edge_node.types.h"
#include "service/modules/edge_node/firmware/firmware.service.h"
#include "service/utils/log.h"
#include "service/utils/uuid.h"

namespace service::edge_node {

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
    static constexpr std::int64_t kDhcpServerNetworkConfigVersion = 4;

    static ruvia::task<void> scheduleFirmwareCleanup(service::middleware::RequestContext& c, std::string_view stage);

    // 恢复认领只需覆盖同一进程实例内各 Worker 的启动窗口；过期仅用于清理键。
    static constexpr std::chrono::milliseconds kUploadRecoveryClaimTtl = std::chrono::hours(24);
    // 上传目录锁被占用时重新认领恢复的间隔；共享锁只覆盖创建暂存文件的瞬间。
    static constexpr std::chrono::milliseconds kUploadRecoveryRetry{ 200 };
};

} // namespace service::edge_node
