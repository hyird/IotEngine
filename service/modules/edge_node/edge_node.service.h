#pragma once

#include <algorithm>
#include <any>
#include <array>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <edge.pb.h>
#include <exception>
#include <filesystem>
#include <fstream>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <ruvia/blocking_pool.h>
#include <ruvia/crypto.h>
#include <ruvia/db_executor.h>
#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <cerrno>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

#include <ruvia/binary_text_encoding.h>
#include <ruvia/context.h>
#include <ruvia/db_pg.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task_scope.h>
#include <ruvia/websocket.h>
#include <ruvia/worker_signal.h>
#include <ruvia/worker_timer.h>

#include "service/common/advisory_lock.h"
#include "service/common/database.h"
#include "service/common/feature_ports.h"
#include "service/common/http.h"
#include "service/common/message_edge.h"
#include "service/common/message_envelope.h"
#include "service/common/message_live.h"
#include "service/common/message_rpc.h"
#include "service/common/message_vpn.h"
#include "service/common/redis_scope.h"
#include "service/common/timestamp.h"
#include "service/common/uuid.h"
#include "service/common/worker.h"
#include "service/middleware/auth.h"
#include "service/middleware/request_context.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/edge_node/edge_node.error.h"
#include "service/modules/edge_node/edge_node.types.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/modules/vpn/vpn.entity.h"
#include "service/modules/vpn/vpn.service.h"
#include "service/utils/base64.h"
#include "service/utils/json.h"
#include "service/utils/log.h"
#include "service/utils/uuid.h"

namespace service::edge_node::debug {

inline ruvia::task<void> confirmSubscription(ruvia::redis_subscription& subscription, std::string_view topic) {
    const std::array<std::string_view, 1> channels{ topic };
    co_await subscription.subscribe(channels);
    const auto event = co_await subscription.read();
    const auto* confirmation = event ? event->confirmation() : nullptr;
    if (!confirmation || confirmation->kind() != ruvia::redis_pubsub_confirmation_kind::subscribed || confirmation->name() != topic) {
        throw std::runtime_error("edge debug subscription was not confirmed");
    }
}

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

// Registry invoker of one typed event: owns and validates the body, then runs
// the handler on the accepting worker.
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

namespace module_pb = ::iot::edge::v1;
namespace sql = service::common::database;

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
        void release() noexcept;

        std::filesystem::path path_;
        bool created_{}, locked_{};
#ifdef _WIN32
        HANDLE handle_{ INVALID_HANDLE_VALUE };
        OVERLAPPED overlap_{};
#else
        int descriptor_{ -1 };
#endif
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
        void release() noexcept;

        bool locked_{};
#ifdef _WIN32
        HANDLE handle_{ INVALID_HANDLE_VALUE };
#else
        int descriptor_{ -1 };
#endif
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

class EdgeService {
  public:
    static EdgeService& instance() {
        static thread_local EdgeService service;
        return service;
    }

    template <typename Context>
    ruvia::task<std::string> dtuChannels(Context& c, std::string_view nodeId) {
        co_await requireNodeAccess(c, nodeId, "read");
        auto nodeBuilder = db(c).template repository<entities::EdgeNodeEntity>().query_builder();
        nodeBuilder.select({ { "capability", booleanText(ruvia::pg_expr::json_get_text(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"capability">()), "dtu")) } }).where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid));
        const auto nodes = co_await nodeBuilder.get_raw_many();
        if (nodes.empty()) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        std::string result = nodes.front()[0].template as<bool>().value_or(false) ? "{\"supported\":true,\"channels\":[" : "{\"supported\":false,\"channels\":[";
        auto queryBuilder = db(c).template repository<entities::EdgeDtuEntity>().query_builder();
        const auto mergedChannel = ruvia::pg_expr::jsonb_set(
                                       ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"config">()),
                                       { "status" },
                                       ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"status">())
        )
                                       .cast(Type::text);
        queryBuilder.select({ { "channel", mergedChannel } }).where(ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid)).order_by(ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"channel_id">()));
        const auto rows = co_await queryBuilder.get_raw_many();
        bool first = true;
        for (const auto& row : rows) {
            if (!first) {
                result += ',';
            }
            first = false;
            result += row[0].template as<std::string_view>().value_or("{}");
        }
        co_return result + "]}";
    }

    template <typename Context>
    ruvia::task<IoStateDto> ioState(Context& c, std::string_view nodeId) {
        co_await requireNodeAccess(c, nodeId, "read");
        const auto io = co_await redis(c).mget(service::message::edge::sessionKey(nodeId), service::message::edge::ioStateKey(nodeId));
        auto database = db(c);
        co_return co_await loadIoState(database, nodeId, io[0], io[1]);
    }

    template <typename Context>
    ruvia::task<TaskDto> controlIo(Context& c, std::string_view nodeId, const IoControlBody& body) {
        using Task = entities::EdgeTaskEntity;
        co_await requireNodeAccess(c, nodeId, "control");
        const auto id = body.template get<"idempotencyKey">().view();
        const auto channel = body.template get<"channel">().view();
        const auto sessionKey = service::message::edge::sessionKey(nodeId);
        const auto preLease = co_await redis(c).get(sessionKey);
        if (!preLease || preLease->empty()) {
            service::common::fail(17004, "节点离线、状态尚未就绪或固件不支持节点 IO 控制", 409);
        }
        // 同时读取会话与快照；持有事务连接时只查询数据库，命令仍绑定原会话。
        const auto io = co_await redis(c).mget(sessionKey, service::message::edge::ioStateKey(nodeId));
        TaskDto answer{};
        answer.template set<"id">(id).template set<"taskType">(service::message::edge::kIoTaskType);
        const auto deadline = co_await db(c).in_transaction([&c, nodeId, &body, id, channel, &preLease, &io, &answer](ruvia::db_transaction& transaction) -> ruvia::task<std::optional<std::int64_t>> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
            ruvia::db_find_options existing;
            existing.where_ = Task::column<"id">() == id;
            if (const auto previous = co_await transaction.template repository<Task>().find_first(existing)) {
                if (previous->template get<"node_id">() != nodeId || std::string_view(previous->template get<"created_by">()) != std::string_view(c.userId) || previous->template get<"task_type">() != service::message::edge::kIoTaskType) {
                    service::common::fail(17006, "该操作标识已被其他请求使用", 409);
                }
                const auto request = std::move(ruvia::parse_json<service::message::edge::IoTaskRequest>(previous->template get<"request">())).value();
                if (request.template get<"channel">().view() != channel || request.template get<"value">() != body.template get<"value">()) {
                    service::common::fail(17006, "该操作标识已被其他请求使用", 409);
                }
                answer.template set<"status">(previous->template get<"status">());
                co_return std::nullopt;
            }
            const auto state = co_await loadIoState(transaction, nodeId, io[0], io[1]);
            if (!state.template get<"online">() || !state.template get<"current">() || !state.template get<"controlSupported">()) {
                service::common::fail(17004, "节点离线、状态尚未就绪或固件不支持节点 IO 控制", 409);
            }
            const auto& channels = state.template get<"channels">();
            const auto target = std::ranges::find_if(channels, [&](const auto& row) {
                return row.template get<"state">().template get<"channel">().view() == channel;
            });
            if (target == channels.end() || target->template get<"state">().template get<"kind">().view() != "DO" || !target->template get<"state">().template get<"available">() || !target->template get<"state">().template get<"controllable">()) {
                service::common::fail(17004, "该 IO 通道不可控制", 409);
            }
            if (!target->template get<"bindings">().empty() || target->template get<"pending">()) {
                service::common::fail(17006, "该 IO 通道已绑定设备或有未完成的控制操作", 409);
            }
            if (preLease != io[0]) {
                service::common::fail(17019, "节点会话已变化，请刷新后重试", 409);
            }
            ruvia::db_query clock;
            clock.select({ ruvia::db_expr::binary(ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ruvia::pg_expr::clock_timestamp()), Op::multiply, ruvia::db_expr::value(std::int64_t{ 1000 })).cast(Type::big_int).as("now") });
            const auto statement = clock.compile(ruvia::db_driver::postgresql);
            const auto times = co_await transaction.query(statement.sql(), statement.params());
            const auto startBefore = times.front()[0].template as<std::int64_t>().value() + 10000;
            service::message::edge::IoTaskRequest request{};
            request.template set<"channel">(channel).template set<"value">(body.template get<"value">()).template set<"session">(*preLease).template set<"startBeforeMs">(startBefore);
            const auto json = ruvia::to_json(request);
            Task task;
            task.template set<"id">(id).template set<"node_id">(nodeId).template set<"task_type">(service::message::edge::kIoTaskType).template set<"created_by">(c.userId).template set<"request">(std::string_view(json.data(), json.size()));
            (void)co_await transaction.template repository<Task>().insert(task);
            co_return startBefore;
        });
        if (!deadline) {
            co_return answer;
        }
        co_await service::system::OutboxService::notifyCommitted(c);
        module_pb::CommandRequest command;
        std::uint8_t bytes[16]{};
        (void)service::common::uuidBytes(id, bytes);
        command.set_command_id(binary(bytes, sizeof(bytes)));
        command.set_external_io(true);
        command.set_node_io_channel(std::string(channel));
        command.set_start_before_ms(*deadline);
        command.set_timeout_ms(3000);
        auto* value = command.add_values();
        value->set_element_id(std::string(channel));
        value->mutable_expected()->set_kind(module_pb::VALUE_STRING);
        value->mutable_expected()->set_string_value(body.template get<"value">() ? "1" : "0");
        co_await queueControl(c, nodeId, service::message::edge::kQueueIoOperation, command);
        answer.template set<"status">("pending");
        co_return answer;
    }

    template <typename Context>
    ruvia::task<void> saveDtuChannel(Context& c, std::string_view nodeId, const DtuChannelBody& body) {
        co_await requireNodeAccess(c, nodeId, "write");
        co_await requireNodeCapability(c, nodeId, "dtu", "DTU 透传");
        const auto stringValue = [](const auto& value, std::string_view fallback) {
            return value ? value->view() : fallback;
        };
        module_pb::DtuConfig config;
        std::array<std::uint8_t, 16> id{};
        const auto channelId = body.get<"channelId">().view();
        if (!service::common::uuidBytes(channelId, id)) {
            service::common::fail(17003, "通道 ID 无效", 400);
        }
        config.set_channel_id(binary(id.data(), id.size()));
        config.set_name(body.get<"name">().view());
        config.set_enabled(body.get<"enabled">());
        config.set_debug_enabled(body.get<"debugEnabled">().value_or(false));
        config.set_north_host(body.get<"northHost">().view());
        config.set_north_port(static_cast<std::uint32_t>(body.get<"northPort">()));
        config.set_max_clients(static_cast<std::uint32_t>(body.get<"maxClients">()));
        config.set_queue_bytes(static_cast<std::uint32_t>(body.get<"queueBytes">()));
        config.set_serial_frame_ms(static_cast<std::uint32_t>(body.get<"serialFrameMs">()));
        config.set_uplink_only(body.get<"uplinkOnly">().value_or(false));
        const auto mode = body.get<"southMode">().view();
        if (mode == "serial") {
            const auto path = stringValue(body.get<"serialPath">(), "");
            const auto baud = body.get<"baudRate">().value_or(9600);
            const auto bits = body.get<"dataBits">().value_or(8);
            const auto stops = body.get<"stopBits">().value_or(1);
            const auto parity = stringValue(body.get<"parity">(), "none");
            constexpr std::array<std::int64_t, 11> rates{ 300, 600, 1200, 2400, 4800, 9600, 19200, 38400, 57600, 115200, 230400 };
            if (!path.starts_with("/dev/") || std::ranges::find(rates, baud) == rates.end() || bits < 5 || bits > 8 || stops < 1 || stops > 2 ||
                (parity != "none" && parity != "even" && parity != "odd")) {
                service::common::fail(17003, "串口参数无效", 400);
            }
            config.set_south_mode(module_pb::LINK_MODE_SERIAL);
            auto* serial = config.mutable_serial();
            serial->set_channel(path.data(), path.size());
            serial->set_baud_rate(static_cast<std::uint32_t>(baud));
            serial->set_data_bits(static_cast<std::uint32_t>(bits));
            serial->set_stop_bits(static_cast<std::uint32_t>(stops));
            serial->set_parity(parity.data(), parity.size());
            serial->set_rs485(body.get<"rs485">().value_or(false));
        } else {
            const auto host = stringValue(body.get<"southHost">(), "");
            if (host.empty() || !body.get<"southPort">()) {
                service::common::fail(17003, "请输入南向地址和端口", 400);
            }
            config.set_south_mode(mode == "tcp_server" ? module_pb::LINK_MODE_TCP_SERVER : module_pb::LINK_MODE_TCP_CLIENT);
            config.set_south_host(host.data(), host.size());
            config.set_south_port(static_cast<std::uint32_t>(*body.get<"southPort">()));
        }
        const auto decodePacket = [](std::string_view hex) {
            if (hex.size() > 512 || hex.size() % 2) {
                service::common::fail(17003, "报文 HEX 必须为完整字节且不超过 256 字节", 400);
            }
            std::string packet(hex.size() / 2, '\0');
            if (!ruvia::decode_hex(hex, std::as_writable_bytes(std::span(packet)))) {
                service::common::fail(17003, "报文 HEX 无效", 400);
            }
            return packet;
        };
        config.set_registration(decodePacket(stringValue(body.get<"registrationHex">(), "")));
        config.set_heartbeat(decodePacket(stringValue(body.get<"heartbeatHex">(), "")));
        const auto heartbeatInterval = body.get<"heartbeatIntervalSec">().value_or(0);
        if (heartbeatInterval < 0 || heartbeatInterval > 86400 || (heartbeatInterval && config.heartbeat().empty())) {
            service::common::fail(17003, "心跳间隔应为 0～86400 秒，启用时须填写心跳包", 400);
        }
        config.set_heartbeat_interval_sec(static_cast<std::uint32_t>(heartbeatInterval));
        const auto validHost = [](std::string_view host) {
            return !host.empty() && std::ranges::all_of(host, [](unsigned char value) {
                return std::isalnum(value) || value == '.' || value == '-' || value == '_' || value == ':' || value == '%';
            });
        };
        if (!validHost(config.north_host()) || (mode != "serial" && !validHost(config.south_host()))) {
            service::common::fail(17003, "地址只能填写域名或 IP，不能包含空白、URL 或控制字符", 400);
        }
        std::string wire;
        if (!config.SerializeToString(&wire)) {
            service::common::fail(17010, "透传配置编码失败", 500);
        }
        const auto encoded = ruvia::encode_lower_hex(wire);
        co_await db(c).in_transaction([nodeId, channelId, &config, mode, &body, &encoded](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            auto lockBuilder = transaction.template repository<entities::EdgeNodeEntity>().query_builder();
            lockBuilder.select({ { "id", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) } }).where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid)).lock({ .mode_ = ruvia::db_row_lock::update });
            (void)co_await lockBuilder.get_raw_many();
            auto existingBuilder = transaction.template repository<entities::EdgeDtuEntity>().query_builder();
            existingBuilder.select({ { "channel_id", ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"channel_id">()).cast(Type::text) }, { "wire_hex", ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"wire_hex">()) } }).where(ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid));
            const auto rows = co_await existingBuilder.get_raw_many();
            bool found = false;
            for (const auto& row : rows) {
                if (row[0].template as<std::string_view>().value_or("") == channelId) {
                    found = true;
                    continue;
                }
                if (!config.enabled()) {
                    continue;
                }
                const auto encodedOther = row[1].template as<std::string_view>().value_or("");
                std::string wireOther(encodedOther.size() / 2, '\0');
                module_pb::DtuConfig other;
                // Stored DTU records historically consume complete octets only.
                if (!ruvia::decode_hex(encodedOther.substr(0, wireOther.size() * 2), std::as_writable_bytes(std::span(wireOther))) || !other.ParseFromString(wireOther)) {
                    service::common::fail(17010, "已存透传配置无法解析", 500);
                }
                if (!other.enabled() || other.south_mode() != config.south_mode()) {
                    continue;
                }
                if ((mode == "serial" && other.serial().channel() == config.serial().channel()) ||
                    (mode == "tcp_server" && other.south_port() == config.south_port())) {
                    service::common::fail(17006, "该南向串口或监听端口已被另一个透传通道占用", 409);
                }
            }
            if (!found && rows.size() >= 8) {
                service::common::fail(17006, "每个节点最多 8 个透传通道", 409);
            }
            const std::array<std::string_view, 4> saveColumns{ entities::EdgeDtuEntity::column_name<"node_id">(), entities::EdgeDtuEntity::column_name<"channel_id">(), entities::EdgeDtuEntity::column_name<"config">(), entities::EdgeDtuEntity::column_name<"wire_hex">() };
            auto saveBuilder = transaction.template repository<entities::EdgeDtuEntity>().insert_builder();
            ruvia::db_values_builder saveValues(saveColumns);
            const auto serializedConfig = ruvia::to_json(body);
            saveValues.row({ ruvia::db_expr::value(nodeId).cast(Type::uuid), ruvia::db_expr::value(channelId).cast(Type::uuid), ruvia::db_expr::value(serializedConfig).cast(Type::jsonb), ruvia::db_expr::value(encoded) });
            ruvia::db_conflict_options conflict;

            const std::array<ruvia::borrowed_text, 2> conflictColumns1{ { entities::EdgeDtuEntity::column_name<"node_id">(), entities::EdgeDtuEntity::column_name<"channel_id">() } };
            conflict.conflict_target_ = conflictColumns1;

            const std::array<ruvia::db_assignment, 3> conflictUpdates2{ { { entities::EdgeDtuEntity::column_name<"config">(), ruvia::db_expr::excluded(entities::EdgeDtuEntity::column_name<"config">()) }, { entities::EdgeDtuEntity::column_name<"wire_hex">(), ruvia::db_expr::excluded(entities::EdgeDtuEntity::column_name<"wire_hex">()) }, { entities::EdgeDtuEntity::column_name<"status">(), ruvia::db_expr::value("{}").cast(Type::jsonb) } } };
            conflict.update_set_ = conflictUpdates2;

            saveBuilder.insert_from(saveColumns, saveValues.query()).on_conflict(conflict);
            (void)co_await saveBuilder.execute();
        });
        co_await service::system::OutboxService::notifyCommitted(c);
        try {
            (void)co_await queueSnapshot(c, nodeId, c.userId);
        } catch (...) {
            service::common::fail(17005, "配置已保存，下发未成功，请点击同步配置重试", 502);
        }
    }

    template <typename Context>
    ruvia::task<void> deleteDtuChannel(Context& c, std::string_view nodeId, std::string_view channelId) {
        co_await requireNodeAccess(c, nodeId, "write");
        ruvia::db_query query;
        auto queryBuilder = db(c).template repository<entities::EdgeDtuEntity>().delete_builder();
        queryBuilder.where(ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"channel_id">()) == ruvia::db_expr::value(channelId).cast(Type::uuid));
        if ((co_await queryBuilder.execute()).affected_rows() > 0) {
            co_await service::system::OutboxService::notifyCommitted(c);
        }
        try {
            (void)co_await queueSnapshot(c, nodeId, c.userId);
        } catch (...) {
            service::common::fail(17005, "配置已删除，下发未成功，请点击同步配置重试", 502);
        }
    }

    template <typename Context>
    ruvia::task<void> syncNode(Context& c, std::string_view nodeId) {
        co_await requireNodeAccess(c, nodeId, "control");
        (void)co_await queueSnapshot(c, nodeId, c.userId);
    }

    template <typename Context>
    static ruvia::task<std::uint64_t> queueSnapshot(Context& context, std::string_view nodeId, std::string_view userId) {
        if (!ruvia::uuid::try_parse(nodeId)) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        const auto& port = service::common::requirePort<service::common::EdgeControlPort>(context, "Edge control port is not registered");
        std::int64_t revision = -1;
        if constexpr (std::is_same_v<std::remove_cvref_t<Context>, ruvia::web_worker_context>) {
            revision = co_await port.queueSnapshotFromWorker(context, nodeId, userId);
        } else {
            revision = co_await port.queueSnapshot(service::common::connectionContext(context), nodeId, userId);
        }
        if (revision < 0) {
            service::common::fail(17005, "边缘配置生成失败", 502);
        }
        co_return static_cast<std::uint64_t>(revision);
    }

    template <typename Context>
    ruvia::task<void> reorderNodes(Context& c, const ReorderNodesBody& body) {
        co_await service::middleware::authPort(c).requirePermission(c, c.userId, "iot:edge:edit");
        const auto& entries = body.template get<"nodeIds">();
        if (entries.empty() || entries.size() > 1000) {
            service::common::fail(17003, "单次必须排序 1 - 1000 个节点", 400);
        }
        std::map<std::string, std::size_t, std::less<>> requested;
        for (std::size_t index = 0; index < entries.size(); ++index) {
            const auto id = ruvia::uuid::try_parse(entries[index].view());
            if (!id || !requested.emplace(id->to_string(), index).second) {
                service::common::fail(17003, "节点排序列表包含无效或重复的节点 ID", 400);
            }
        }
        const bool reordered = co_await db(c).in_transaction([&requested, &entries](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kEdgeNodeOrder);
            // Match the UUID lock order used by device connection changes. The
            // locked CTE is then read in card order without changing lock order.
            ruvia::db_query locked;
            locked.select({ ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()), ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"sort_order">()), ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"created_at">()) })
                .from(entities::EdgeNodeEntity::table_name())
                .order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()))
                .lock({ .mode_ = ruvia::db_row_lock::update });
            auto nodes = transaction.template repository<entities::EdgeNodeEntity>().query_builder();
            nodes.with("locked_nodes", locked).from_cte("locked_nodes").select({ { "id", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()).cast(Type::text) }, { "sort_order", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"sort_order">()) } }).order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"sort_order">())).add_order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"created_at">()), ruvia::order_direction::desc).add_order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()));
            const auto rows = co_await nodes.get_raw_many();
            std::vector<std::size_t> requestedRows(entries.size());
            std::size_t selected = 0;
            for (std::size_t index = 0; index < rows.size(); ++index) {
                if (const auto found = requested.find(rows[index][0].template as<std::string_view>().value_or("")); found != requested.end()) {
                    requestedRows[found->second] = index;
                    ++selected;
                }
            }
            if (selected != entries.size()) {
                service::common::fail(17001, "排序节点不存在", 404);
            }
            if (rows.size() > static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max())) {
                service::common::fail(17003, "节点排序范围过大", 400);
            }
            // Only submitted nodes exchange their existing slots. Normalizing tied
            // ranks preserves every unsubmitted node's position and relative order.
            selected = 0;
            bool changed = false;
            for (std::size_t index = 0; index < rows.size(); ++index) {
                if (requested.contains(rows[index][0].template as<std::string_view>().value_or(""))) {
                    changed = changed || requestedRows[selected] != index;
                    ++selected;
                }
            }
            if (!changed) {
                co_return false;
            }
            selected = 0;
            for (std::size_t index = 0; index < rows.size(); ++index) {
                const auto source = requested.contains(rows[index][0].template as<std::string_view>().value_or(""))
                    ? requestedRows[selected++]
                    : index;
                if (rows[source][1].template as<std::int64_t>().value_or(0) == static_cast<std::int64_t>(index)) {
                    continue;
                }
                auto ordered = transaction.template repository<entities::EdgeNodeEntity>().update_builder();
                ordered.set(entities::EdgeNodeEntity::column<"sort_order">().set(static_cast<std::int32_t>(index)))
                    .where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(rows[source][0].template as<std::string_view>().value_or("")).cast(Type::uuid));
                (void)co_await ordered.execute();
            }
            co_return true;
        });
        if (reordered) {
            co_await service::system::OutboxService::notifyCommitted(c);
        }
    }

    template <typename Context>
    ruvia::task<ruvia::boxed_array<EdgeNodeDto>> inventory(Context& c) {
        auto query = nodeSelect(db(c));
        co_await applyEdgeNodeScope(c, query);
        query.order_by(ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"sort_order">()))
            .add_order_by(ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"created_at">()), ruvia::order_direction::desc)
            .add_order_by(ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"id">()));
        co_return co_await nodeRows(c, query);
    }

    // Inventory rows of `ids` that still exist (same row shape as inventory()).
    template <typename Context>
    ruvia::task<ruvia::boxed_array<EdgeNodeDto>> inventory(Context& c, const service::message::live::ChangeSet::Ids& ids) {
        auto query = nodeSelect(db(c));
        const auto values = uuidList(ids);
        if (values.empty()) {
            co_return ruvia::boxed_array<EdgeNodeDto>{};
        }
        query.where(ruvia::db_expr::binary(ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"id">()), Op::in, ruvia::db_expr::list(values)).is_true());
        co_await applyEdgeNodeScope(c, query);
        query.order_by(ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"sort_order">()))
            .add_order_by(ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"created_at">()), ruvia::order_direction::desc)
            .add_order_by(ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"id">()));
        co_return co_await nodeRows(c, query);
    }

    // Node ids whose inventory row may differ after `changes`. nullopt: a change
    // is not entity-scoped and the whole inventory must be resent. `vpnNodes`
    // are nodes last shown with VPN routes; a removed peer is no longer found
    // through its network, so they are re-read on every VPN change.
    template <typename Context>
    ruvia::task<std::optional<service::message::live::ChangeSet::Ids>> changedNodeIds(Context& c, const service::message::live::ChangeSet& changes, const service::message::live::ChangeSet::Ids& vpnNodes) {
        namespace topic = service::message::live::topic;
        service::message::live::ChangeSet::Ids result;
        if (const auto* ids = changes.find(topic::kEdge)) {
            if (!*ids) {
                co_return std::nullopt;
            }
            result.insert((*ids)->begin(), (*ids)->end());
        }
        if (const auto* ids = changes.find(topic::kEdgeGroup)) {
            if (!*ids) {
                co_return std::nullopt;
            }
            const auto groups = uuidList(**ids);
            if (!groups.empty()) {
                auto queryBuilder = db(c).template repository<entities::EdgeNodeEntity>().query_builder();
                queryBuilder.select({ { "id", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()).cast(Type::text) } }).where(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"group_id">()), Op::in, ruvia::db_expr::list(groups)).is_true());
                for (const auto& row : co_await queryBuilder.get_raw_many()) {
                    result.emplace(row[0].template as<std::string_view>().value_or(std::string_view{}));
                }
            }
        }
        if (const auto* ids = changes.find(topic::kVpn)) {
            if (!*ids) {
                co_return std::nullopt;
            }
            result.insert(vpnNodes.begin(), vpnNodes.end());
            for (const auto& node : co_await networkNodes(c, **ids)) {
                result.insert(node);
            }
        }
        co_return result;
    }

    // Edge nodes holding a VPN peer in one of `networks`.
    template <typename Context>
    ruvia::task<service::message::live::ChangeSet::Ids> networkNodes(Context& c, const service::message::live::ChangeSet::Ids& networks) {
        service::message::live::ChangeSet::Ids result;
        const auto values = uuidList(networks);
        if (values.empty()) {
            co_return result;
        }
        const auto node = ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">());
        auto queryBuilder = db(c).template repository<service::vpn::entities::VpnPeerEntity>().query_builder();
        queryBuilder.select({ { "value0", ruvia::db_expr(node).cast(Type::text) } }).where(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">()), Op::in, ruvia::db_expr::list(values)).is_true()).and_where(node.is_not_null());
        for (const auto& row : co_await queryBuilder.get_raw_many()) {
            result.emplace(row[0].template as<std::string_view>().value_or(std::string_view{}));
        }
        co_return result;
    }

    // VPN networks in which `nodeId` holds a peer.
    template <typename Context>
    ruvia::task<service::message::live::ChangeSet::Ids> nodeNetworks(Context& c, std::string_view nodeId) {
        service::message::live::ChangeSet::Ids result;
        auto queryBuilder = db(c).template repository<service::vpn::entities::VpnPeerEntity>().query_builder();
        queryBuilder.select({ { "network_id", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">()).cast(Type::text) } }).where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid));
        for (const auto& row : co_await queryBuilder.get_raw_many()) {
            result.emplace(row[0].template as<std::string_view>().value_or(std::string_view{}));
        }
        co_return result;
    }

    template <typename Context>
    ruvia::task<std::string> vpnState(Context& c, std::string_view nodeId) {
        co_await service::middleware::authPort(c).requirePermission(c, c.userId, "iot:vpn:query");
        co_await requireNodeAccess(c, nodeId, "read");
        const auto peers = co_await service::vpn::VpnService::instance().peers(c, std::nullopt, nodeId);
        const auto routes = co_await service::vpn::VpnService::instance().routes(c, std::nullopt, nodeId);
        co_return "{\"peers\":" + peers + ",\"routes\":" + routes + "}";
    }

    template <typename Context>
    ruvia::task<EdgePageDto> list(Context& c, std::int64_t page, std::int64_t pageSize, std::optional<std::string_view> keyword, std::optional<std::string_view> status, std::optional<std::string_view> groupId) {
        page = std::max<std::int64_t>(1, page);
        pageSize = std::clamp<std::int64_t>(pageSize, 1, 100);
        if (page - 1 > std::numeric_limits<std::int64_t>::max() / pageSize) {
            service::common::fail(17003, "分页范围无效", 400);
        }
        auto countBuilder = db(c).template repository<entities::EdgeNodeEntity>().query_builder("node");
        countBuilder.select({ { "value0", ruvia::db_expr::count() } }).template join<entities::EdgeNodeGroupEntity>(ruvia::db_join_type::left, "group_item", ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"group_id">()) == ruvia::db_expr::table_column("group_item", entities::EdgeNodeGroupEntity::column_name<"id">()));
        applyNodeFilters(countBuilder, keyword, status, groupId);
        co_await applyEdgeNodeScope(c, countBuilder);
        const auto countRows = co_await countBuilder.get_raw_many();
        const auto total = countRows.empty()
            ? std::int64_t{ 0 }
            : countRows.front()[0].template as<std::int64_t>().value_or(0);

        auto query = nodeSelect(db(c));
        applyNodeFilters(query, keyword, status, groupId);
        co_await applyEdgeNodeScope(c, query);
        query.order_by(ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"sort_order">()))
            .add_order_by(ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"created_at">()), ruvia::order_direction::desc)
            .add_order_by(ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"id">()))
            .limit(static_cast<std::uint64_t>(pageSize))
            .offset(static_cast<std::uint64_t>((page - 1) * pageSize));
        const auto rows = co_await query.get_raw_many();
        ruvia::boxed_array<EdgeNodeDto> nodes{};
        co_await fillNodes(c, nodes, rows);
        EdgePageDto result{};
        result.template set<"list">(std::move(nodes))
            .template set<"total">(total)
            .template set<"page">(page)
            .template set<"pageSize">(pageSize)
            .template set<"totalPages">(total == 0 ? 0 : (total + pageSize - 1) / pageSize);
        co_return result;
    }

    template <typename Context>
    ruvia::task<ruvia::boxed_array<EdgeGroupDto>> groups(Context& c) {
        ruvia::db_query query;
        const auto groupId = ruvia::db_expr::table_column("group_item", entities::EdgeNodeGroupEntity::column_name<"id">());
        const auto parentId = ruvia::db_expr::table_column("group_item", entities::EdgeNodeGroupEntity::column_name<"parent_id">());
        const auto name = ruvia::db_expr::table_column("group_item", entities::EdgeNodeGroupEntity::column_name<"name">());
        const auto status = ruvia::db_expr::table_column("group_item", entities::EdgeNodeGroupEntity::column_name<"status">());
        const auto sortOrder = ruvia::db_expr::table_column("group_item", entities::EdgeNodeGroupEntity::column_name<"sort_order">());
        const auto remark = ruvia::db_expr::table_column("group_item", entities::EdgeNodeGroupEntity::column_name<"remark">());
        auto queryBuilder = db(c).template repository<entities::EdgeNodeGroupEntity>().query_builder("group_item");
        queryBuilder.select({ { "value0", ruvia::db_expr(groupId).cast(ruvia::db_data_type::text) }, { "value1", name }, { "value2", ruvia::db_expr::coalesce({ ruvia::db_expr(parentId).cast(ruvia::db_data_type::text), ruvia::db_expr::value("").cast(ruvia::db_data_type::text) }) }, { "value3", status }, { "value4", sortOrder }, { "value5", ruvia::db_expr::coalesce({ remark, ruvia::db_expr::value("").cast(ruvia::db_data_type::text) }) }, { "id", ruvia::db_expr::count(ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"id">())) } }).template join<entities::EdgeNodeEntity>(ruvia::db_join_type::left, "node", (ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"group_id">()) == groupId)).where(ruvia::db_expr::table_column("group_item", entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null()).group_by({ groupId, name, parentId, status, sortOrder, remark }).order_by(sortOrder).add_order_by(groupId);
        const auto rows = co_await queryBuilder.get_raw_many();
        ruvia::boxed_array<EdgeGroupDto> result{};
        for (const auto& row : rows) {
            auto& item = result.emplace_back();
            item.template set<"id">(row[0].template as<std::string_view>().value_or(std::string_view{}));
            item.template set<"name">(row[1].template as<std::string_view>().value_or(std::string_view{}));
            item.template set<"parentId">(row[2].template as<std::string_view>().value_or(std::string_view{}));
            item.template set<"status">(row[3].template as<std::string_view>().value_or(std::string_view{}));
            item.template set<"sortOrder">(row[4].template as<std::int64_t>().value_or(0));
            item.template set<"remark">(row[5].template as<std::string_view>().value_or(std::string_view{}));
            item.template set<"nodeCount">(row[6].template as<std::int64_t>().value_or(0));
        }
        co_return result;
    }

    template <typename Context>
    ruvia::task<void> createGroup(Context& c, const EdgeGroupBody& body) {
        const auto name = std::string(body.get<"name">().view());
        const auto parentId = body.get<"parentId">()
            ? std::string(body.get<"parentId">()->view())
            : std::string{};
        co_await validateGroupParent(c, parentId, {});
        ruvia::db_query duplicate;
        auto duplicateBuilder = db(c).template repository<entities::EdgeNodeGroupEntity>().query_builder();
        duplicateBuilder.select({ { "value0", ruvia::db_expr::value(1).cast(ruvia::db_data_type::integer) } }).where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"name">()) == name).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null()).limit(1);
        const auto duplicateRows = co_await duplicateBuilder.get_raw_many();
        if (!duplicateRows.empty()) {
            service::common::fail(17002, "边缘节点分组名称已存在", 409);
        }
        const auto status = body.get<"status">()
            ? std::string(body.get<"status">()->view())
            : std::string{ "enabled" };
        const auto sortOrder = body.get<"sortOrder">();
        const auto remark = body.get<"remark">()
            ? std::string(body.get<"remark">()->view())
            : std::string{};
        const auto groupId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        const std::array<std::string_view, 7> queryColumns{ entities::EdgeNodeGroupEntity::column_name<"id">(), entities::EdgeNodeGroupEntity::column_name<"name">(), entities::EdgeNodeGroupEntity::column_name<"parent_id">(), entities::EdgeNodeGroupEntity::column_name<"status">(), entities::EdgeNodeGroupEntity::column_name<"sort_order">(), entities::EdgeNodeGroupEntity::column_name<"remark">(), entities::EdgeNodeGroupEntity::column_name<"created_by">() };
        auto queryBuilder = db(c).template repository<entities::EdgeNodeGroupEntity>().insert_builder();
        ruvia::db_values_builder queryValues(queryColumns);
        queryValues.row({ ruvia::db_expr::value(groupId).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(name), sql::nullableUuid(parentId), ruvia::db_expr::value(status).cast({ .custom_name_ = "status_enum" }), ruvia::db_expr::value(sortOrder).cast(ruvia::db_data_type::integer), nullableText(remark), ruvia::db_expr::value(c.userId).cast(ruvia::db_data_type::uuid) });
        queryBuilder.insert_from(queryColumns, queryValues.query());
        (void)co_await queryBuilder.execute();
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    ruvia::task<void> updateGroup(Context& c, std::string_view id, const EdgeGroupBody& body) {
        auto currentBuilder = db(c).template repository<entities::EdgeNodeGroupEntity>().query_builder();
        currentBuilder.select({ { "value0", ruvia::db_expr::value(1).cast(ruvia::db_data_type::integer) } }).where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null()).limit(1);
        const auto currentRows = co_await currentBuilder.get_raw_many();
        if (currentRows.empty()) {
            service::common::fail(17001, "边缘节点分组不存在", 404);
        }
        const auto name = std::string(body.get<"name">().view());
        const auto parentId = body.get<"parentId">()
            ? std::string(body.get<"parentId">()->view())
            : std::string{};
        co_await validateGroupParent(c, parentId, id);
        auto duplicateBuilder = db(c).template repository<entities::EdgeNodeGroupEntity>().query_builder();
        duplicateBuilder.select({ { "value0", ruvia::db_expr::value(1).cast(ruvia::db_data_type::integer) } }).where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"name">()) == name).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()) != ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null()).limit(1);
        const auto duplicateRows = co_await duplicateBuilder.get_raw_many();
        if (!duplicateRows.empty()) {
            service::common::fail(17002, "边缘节点分组名称已存在", 409);
        }
        const auto status = body.get<"status">()
            ? std::string(body.get<"status">()->view())
            : std::string{ "enabled" };
        const auto sortOrder = body.get<"sortOrder">();
        const auto remark = body.get<"remark">()
            ? std::string(body.get<"remark">()->view())
            : std::string{};
        auto queryBuilder = db(c).template repository<entities::EdgeNodeGroupEntity>().update_builder();
        queryBuilder.set(entities::EdgeNodeGroupEntity::column<"name">().set(name)).set(entities::EdgeNodeGroupEntity::column<"parent_id">().set(sql::nullableUuid(parentId))).set(entities::EdgeNodeGroupEntity::column<"status">().set(ruvia::db_expr::value(status).cast({ .custom_name_ = "status_enum" }))).set(entities::EdgeNodeGroupEntity::column<"sort_order">().set(ruvia::db_expr::value(sortOrder).cast(ruvia::db_data_type::integer))).set(entities::EdgeNodeGroupEntity::column<"remark">().set(nullableText(remark))).set(entities::EdgeNodeGroupEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null());
        (void)co_await queryBuilder.execute();
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    ruvia::task<void> removeGroup(Context& c, std::string_view id) {
        ruvia::db_query current;
        auto currentBuilder = db(c).template repository<entities::EdgeNodeGroupEntity>().query_builder();
        currentBuilder.select({ { "value0", ruvia::db_expr::value(1).cast(ruvia::db_data_type::integer) } }).where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null()).limit(1);
        const auto currentRows = co_await currentBuilder.get_raw_many();
        if (currentRows.empty()) {
            service::common::fail(17001, "边缘节点分组不存在", 404);
        }

        ruvia::db_query removal;
        const auto targetId = ruvia::db_expr::table_column("target", entities::EdgeNodeGroupEntity::column_name<"id">());
        ruvia::db_query child;
        child.select(ruvia::db_expr::value(1).cast(ruvia::db_data_type::integer))
            .from(entities::EdgeNodeGroupEntity::table_name(), "child")
            .where(ruvia::db_expr::table_column("child", entities::EdgeNodeGroupEntity::column_name<"parent_id">()) == targetId)
            .and_where(ruvia::db_expr::table_column("child", entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null())
            .limit(1);
        ruvia::db_query node;
        node.select(ruvia::db_expr::value(1).cast(ruvia::db_data_type::integer))
            .from(entities::EdgeNodeEntity::table_name(), "node")
            .where(ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"group_id">()) == targetId)
            .limit(1);
        auto removalBuilder = db(c).template repository<entities::EdgeNodeGroupEntity>().update_builder("target");
        removalBuilder.set(entities::EdgeNodeGroupEntity::column<"deleted_at">().set_now()).set(entities::EdgeNodeGroupEntity::column<"updated_at">().set_now()).where(targetId == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::table_column("target", entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null()).and_where(ruvia::db_predicate::not_exists(child)).and_where(ruvia::db_predicate::not_exists(node));
        const auto removed = co_await removalBuilder.execute();
        if (removed.affected_rows() == 0) {
            service::common::fail(17004, "请先移除子分组和边缘节点", 409);
        }
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    ruvia::task<EdgeNodeDto> detail(Context& c, std::string_view id) {
        co_await requireNodeAccess(c, id, "read");
        auto query = nodeSelect(db(c));
        query.where(ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid))
            .limit(1);
        const auto rows = co_await query.get_raw_many();
        if (rows.empty()) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        ruvia::boxed_array<EdgeNodeDto> nodes{};
        co_await fillNodes(c, nodes, rows);
        EdgeNodeDto node = std::move(nodes.front());
        node.template set<"interfaces">(co_await interfaces(c, id));
        const auto& capability = *node.template get<"capability">();
        const bool supportsDhcpServer = capability.template get<"networkConfig">().value_or(false) &&
            capability.template get<"networkConfigVersion">().value_or(0) >= kDhcpServerNetworkConfigVersion;
        node.template set<"networks">(co_await networks(c, id, supportsDhcpServer));
        node.template set<"serialPorts">(co_await serialPorts(c, id));
        node.template set<"tasks">(co_await tasks(c, id));
        co_return node;
    }

    template <typename Context>
    ruvia::task<void> setEnrollment(Context& c, std::string_view id, const EnrollmentBody& body) {
        const auto& statusValue = body.get<"status">();
        if (statusValue.view().empty()) {
            service::common::fail(17003, "注册状态不能为空", 400);
        }
        const std::string status(statusValue.view());
        if (status != "approved") {
            service::common::fail(17003, "注册状态无效", 400);
        }
        const std::string name = body.get<"name">() ? std::string(body.get<"name">()->view()) : std::string{};
        std::string_view stage = "database";
        try {
            const auto key = co_await db(c).in_transaction([&c, id, &status, &name](ruvia::db_transaction& transaction) -> ruvia::task<std::string> {
                auto updateBuilder = transaction.template repository<entities::EdgeNodeEntity>().update_builder();
                updateBuilder.set(entities::EdgeNodeEntity::column<"enrollment_status">().set(status)).set(entities::EdgeNodeEntity::column<"name">().set(nullableText(name))).set(entities::EdgeNodeEntity::column<"approved_by">().set(ruvia::db_expr::value(c.userId).cast(ruvia::db_data_type::uuid))).set(entities::EdgeNodeEntity::column<"approved_at">().set_now()).set(entities::EdgeNodeEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).returning({ { "imei", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"imei">()) } });
                const auto updated = co_await updateBuilder.get_raw_many();
                if (updated.empty()) {
                    service::common::fail(17001, "边缘节点不存在", 404);
                }
                co_await service::auth::ResourceAcl::grantCreatorManage(
                    transaction,
                    c.template worker_state<service::common::UuidV7State>(),
                    c.userId,
                    "edge_node",
                    id
                );
                co_return service::message::edge::authKey(updated.front()[0].template as<std::string_view>().value_or(""));
            });
            co_await service::system::OutboxService::notifyCommitted(c);
            const auto value = std::string(id) + "|" + status;
            stage = "redis";
            (void)co_await redis(c).set(key, value);
            if (status == "approved") {
                try {
                    // Approval must be useful without a second manual click. Queue the
                    // current device snapshot immediately; the gateway will deliver it
                    // as soon as the pending WebSocket becomes an enrolled session.
                    (void)co_await queueSnapshot(c, id, c.userId);
                } catch (const std::exception& error) {
                    // A node may be approved before its first capability projection or
                    // before it has any configurable devices. Approval itself must not
                    // fail in those compatible/empty cases; the existing heartbeat retry
                    // and manual sync endpoint remain available.
                    LOG_WARN << "edge enrollment initial config sync skipped: node_id=" << id
                             << " error=" << error.what();
                } catch (...) {
                    LOG_WARN << "edge enrollment initial config sync skipped: node_id=" << id
                             << " error=unknown exception";
                }
            }
        } catch (const std::exception& error) {
            LOG_WARN << "edge enrollment update failed: stage=" << stage << " node_id=" << id
                     << " status=" << status << " error=" << error.what();
            throw;
        }
    }

    // 只删除仍处于待处理状态的注册申请；状态谓词与删除在同一语句内，防止并发批准后误删。
    template <typename Database>
    static auto pendingEnrollmentRemoval(Database&& database, std::string_view id) {
        auto removalBuilder = database.template repository<entities::EdgeNodeEntity>().delete_builder();
        removalBuilder.where(entities::EdgeNodeEntity::column<"id">() == id && entities::EdgeNodeEntity::column<"enrollment_status">() == "pending").returning({ { "id", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) } });
        return removalBuilder;
    }

    template <typename Context>
    ruvia::task<void> removeEnrollment(Context& c, std::string_view id) {
        auto queryBuilder = db(c).template repository<entities::EdgeNodeEntity>().query_builder();
        queryBuilder.select({ { "imei", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"imei">()) }, { "enrollment_status", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"enrollment_status">()) } }).where(entities::EdgeNodeEntity::column<"id">() == id).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        const auto imei = std::string(rows.front()[0].template as<std::string_view>().value_or(std::string_view{}));
        if (rows.front()[1].template as<std::string_view>().value_or(std::string_view{}) != "pending") {
            service::common::fail(17008, "只能删除待处理的注册申请", 409);
        }

        co_await db(c).in_transaction([id](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            const auto removal = pendingEnrollmentRemoval(transaction, id);
            try {
                if ((co_await removal.get_raw_many()).empty()) {
                    service::common::fail(17008, "注册状态已变化，请刷新后重试", 409);
                }
            } catch (const ruvia::db_error& error) {
                // 由采集链路的 ON DELETE RESTRICT 外键拒绝删除仍被引用的注册申请。
                if (error.kind() != ruvia::db_error_kind::foreign_key_violation) {
                    throw;
                }
                service::common::fail(17008, "注册申请仍被采集链路引用，无法删除", 409);
            }
        });
        co_await service::system::OutboxService::notifyCommitted(c);
        const std::array<std::string, 7> keys{
            service::message::edge::authKey(imei),
            service::message::edge::sessionKey(id),
            service::message::edge::metadataKey(id),
            service::message::edge::egressKey(id),
            service::message::edge::configKey(id),
            service::message::edge::configRevisionKey(id),
            service::message::edge::ioStateKey(id),
        };
        for (const auto& key : keys) {
            (void)co_await redis(c).del(key);
        }
        // 删除节点会级联删除 edge_task，固件可能失去引用；通知固件回收重算最近截止时间。
        co_await scheduleFirmwareCleanup(c, "remove-enrollment");
    }

    template <typename Context>
    ruvia::task<void> renameNode(Context& c, std::string_view id, const NodeNameBody& body) {
        co_await requireNodeAccess(c, id, "write");
        const auto& nameValue = body.get<"name">();
        if (nameValue.view().empty()) {
            service::common::fail(17003, "节点名称不能为空", 400);
        }
        const std::string name(nameValue.view());
        const bool renamed = co_await db(c).in_transaction([&c, id, &name](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
            auto currentBuilder = transaction.template repository<entities::EdgeNodeEntity>().query_builder();
            currentBuilder.select({ { "name", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"name">()) } }).where(entities::EdgeNodeEntity::column<"id">() == id).lock(ruvia::db_lock_options{});
            const auto nodes = co_await currentBuilder.get_raw_many();
            if (nodes.empty()) {
                service::common::fail(17001, "边缘节点不存在", 404);
            }
            if (nodes.front()[0].template as<std::string_view>().value_or("") == name) {
                co_return false;
            }
            auto updateBuilder = transaction.template repository<entities::EdgeNodeEntity>().update_builder();
            updateBuilder.set(entities::EdgeNodeEntity::column<"name">().set(name)).set(entities::EdgeNodeEntity::column<"updated_at">().set_now()).where(entities::EdgeNodeEntity::column<"id">() == id).returning({ { "id", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) } });
            const auto updated = co_await updateBuilder.get_raw_many();
            if (updated.empty()) {
                service::common::fail(17001, "边缘节点不存在", 404);
            }
            // 链路列表展示边缘连接所属节点名称；节点模块不读取链路表，名称实际变化时通知链路查询。
            co_await service::system::OutboxService::enqueueQueryChange(transaction, "link", "", service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
            co_return true;
        });
        if (renamed) {
            co_await service::system::OutboxService::notifyCommitted(c);
        }
    }

    template <typename Context>
    ruvia::task<void> setNodeGroup(Context& c, std::string_view id, const NodeGroupBody& body) {
        co_await requireNodeAccess(c, id, "write");
        const auto& maybeGroup = body.get<"groupId">();
        if (!maybeGroup) {
            service::common::fail(17003, "节点分组参数不能为空", 400);
        }
        const std::string groupId(maybeGroup->view());
        if (!groupId.empty()) {
            ruvia::db_query group;
            auto groupBuilder = db(c).template repository<entities::EdgeNodeGroupEntity>().query_builder();
            groupBuilder.select({ { "value0", ruvia::db_expr::value(1).cast(ruvia::db_data_type::integer) } }).where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()) == ruvia::db_expr::value(groupId).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"status">()) == ruvia::db_expr::value("enabled").cast({ .custom_name_ = "status_enum" })).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null()).limit(1);
            const auto groupRows = co_await groupBuilder.get_raw_many();
            if (groupRows.empty()) {
                service::common::fail(17001, "边缘节点分组不存在或已停用", 404);
            }
        }
        auto updateBuilder = db(c).template repository<entities::EdgeNodeEntity>().update_builder();
        updateBuilder.set(entities::EdgeNodeEntity::column<"group_id">().set(sql::nullableUuid(groupId))).set(entities::EdgeNodeEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).returning({ { "id", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) } });
        const auto updated = co_await updateBuilder.get_raw_many();
        if (updated.empty()) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    ruvia::task<void> queueNetwork(Context& c, std::string_view nodeId, const NetworkBody& body) {
        co_await requireNodeAccess(c, nodeId, "write");
        const auto& configs = body.get<"interfaces">();
        const auto& preference = body.get<"uplinkPreference">();
        const bool switchMode = body.get<"switchMode">().value_or(false);
        if (configs.empty() && !preference && !switchMode) {
            service::common::fail(17003, "请至少选择一项网络配置", 400);
        }
        if ((preference || switchMode) && !configs.empty()) {
            service::common::fail(17003, "网络预设不能与手动接口配置同时提交", 400);
        }
        const auto networkConfigVersion = co_await requireNetworkManagement(c, nodeId, preference.has_value(), switchMode);
        std::unordered_set<std::string> available;
        std::unordered_map<std::string, std::vector<std::string>> existingNetworks;
        if (!configs.empty()) {
            available = co_await manageableInterfaces(c, nodeId);
            std::unordered_map<std::string, std::vector<std::string>> bridgeMembers;
            {
                auto bridgeBuilder = db(c).template repository<entities::EdgeNodeInterfaceEntity>().query_builder();
                bridgeBuilder
                    .select({
                        { "name", ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"name">()) },
                        { "bridge_ports", ruvia::db_expr::coalesce({ ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"bridge_ports">()), ruvia::db_expr::value("[]").cast(Type::jsonb) }).cast(Type::text) },
                    })
                    .where(ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid))
                    .and_where(ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"is_bridge">()).is_true());
                const auto bridgeRows = co_await bridgeBuilder.get_raw_many();
                for (const auto& row : bridgeRows) {
                    const std::string bridgeName(row[0].template as<std::string_view>().value_or(std::string_view{}));
                    if (bridgeName.empty()) {
                        continue;
                    }
                    std::vector<std::string> members;
                    if (const auto parsed = ruvia::parse_json<ruvia::array<ruvia::string>>(row[1].template as<std::string_view>().value_or("[]")); parsed.has_value()) {
                        for (const auto& entry : parsed.value()) {
                            members.emplace_back(entry.view());
                        }
                    }
                    bridgeMembers.emplace(bridgeName, std::move(members));
                }
            }
            auto existingBuilder = db(c).template repository<entities::EdgeNodeNetworkEntity>().query_builder();
            existingBuilder
                .select({
                    { "name", ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"name">()) },
                    { "is_bridge", ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"is_bridge">()) },
                    { "device", ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"device">()) },
                    { "bridge_ports", ruvia::db_expr::coalesce({ ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"bridge_ports">()), ruvia::db_expr::value("[]").cast(Type::jsonb) }).cast(Type::text) },
                })
                .where(ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid));
            const auto rows = co_await existingBuilder.get_raw_many();
            for (const auto& row : rows) {
                const std::string logicalName(row[0].template as<std::string_view>().value_or(std::string_view{}));
                if (logicalName.empty() || logicalName == "loopback") {
                    continue;
                }
                const bool isBridge = row[1].template as<bool>().value_or(false);
                const std::string dev(row[2].template as<std::string_view>().value_or(std::string_view{}));
                std::vector<std::string> ports;
                if (isBridge) {
                    if (const auto parsed = ruvia::parse_json<ruvia::array<ruvia::string>>(row[3].template as<std::string_view>().value_or("[]")); parsed.has_value()) {
                        for (const auto& entry : parsed.value()) {
                            ports.emplace_back(entry.view());
                        }
                    }
                    if (ports.empty()) {
                        if (const auto found = bridgeMembers.find(dev.empty() ? "br-" + logicalName : dev); found != bridgeMembers.end()) {
                            ports = found->second;
                        }
                    }
                } else if (!dev.empty()) {
                    if (const auto found = bridgeMembers.find(dev); found != bridgeMembers.end() && !found->second.empty()) {
                        ports = found->second;
                    } else {
                        ports.push_back(dev);
                    }
                }
                existingNetworks.emplace(logicalName, std::move(ports));
            }
        }
        std::unordered_set<std::string> touchedOriginalNames;
        for (const auto& config : configs) {
            const std::string operation(config.get<"operation">().view());
            const std::string name(config.get<"name">().view());
            const std::string previousName =
                config.get<"previousName">() ? std::string(config.get<"previousName">()->view())
                                             : std::string{};
            if (operation == "delete") {
                touchedOriginalNames.insert(name);
            } else if (operation == "upsert") {
                touchedOriginalNames.insert(previousName.empty() ? name : previousName);
            }
        }
        std::unordered_set<std::string> names;
        std::unordered_set<std::string> previousNames;
        std::unordered_set<std::string> devices;
        for (const auto& [existingName, ports] : existingNetworks) {
            if (touchedOriginalNames.contains(existingName)) {
                continue;
            }
            for (const auto& port : ports) {
                devices.insert(port);
            }
        }
        const auto taskId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        module_pb::NetworkConfigRequest request;
        std::uint8_t requestId[16]{};
        if (!service::common::uuidBytes(taskId, requestId)) {
            service::common::fail(17010, "边缘命令编码失败", 500);
        }
        request.set_request_id(binary(requestId, 16));
        if (preference) {
            request.set_uplink_preference(preference->view() == service::message::edge::managed_network::k4gFirst ? module_pb::NETWORK_UPLINK_4G_FIRST : module_pb::NETWORK_UPLINK_WIRED_FIRST);
        }
        if (switchMode) {
            request.set_switch_mode(true);
        }
        for (const auto& config : configs) {
            if (config.get<"operation">().view().empty()) {
                service::common::fail(17003, "网络接口操作不能为空", 400);
            }
            if (config.get<"name">().view().empty()) {
                service::common::fail(17003, "逻辑接口名称不能为空", 400);
            }
            const std::string operation(config.get<"operation">().view());
            const std::string name(config.get<"name">().view());
            if (operation != "upsert" && operation != "delete") {
                service::common::fail(17003, "网络接口操作只支持 upsert 或 delete", 400);
            }
            const std::string previousName =
                config.get<"previousName">() ? std::string(config.get<"previousName">()->view())
                                             : std::string{};
            if (!names.emplace(name).second) {
                service::common::fail(17003, "同一请求不能重复配置逻辑接口 " + name, 400);
            }
            if (name == "loopback") {
                service::common::fail(17003, "loopback 接口不允许远程修改", 400);
            }
            if (!previousName.empty()) {
                if (operation != "upsert" || previousName == name ||
                    previousName == "loopback") {
                    service::common::fail(17003, "原逻辑接口名称无效", 400);
                }
                if (!previousNames.emplace(previousName).second) {
                    service::common::fail(
                        17003,
                        "同一请求不能重复修改原逻辑接口 " + previousName,
                        400
                    );
                }
                if (existingNetworks.contains(name) && !touchedOriginalNames.contains(name)) {
                    service::common::fail(17003, "逻辑接口 " + name + " 已存在", 400);
                }
            }
            const auto& dhcpServer = config.get<"dhcpServer">();
            if (dhcpServer.has_value()) {
                if (operation == "delete") {
                    service::common::fail(17003, "删除接口时不能配置 DHCP 服务器", 400);
                }
                if (networkConfigVersion < kDhcpServerNetworkConfigVersion) {
                    service::common::fail(17004, "节点代理版本过旧，请先升级后再配置 DHCP 服务器", 409);
                }
            }

            auto* item = request.add_interfaces();
            item->set_logical_name(name);
            if (operation == "delete") {
                item->set_operation(module_pb::NETWORK_CONFIG_DELETE);
            } else {
                item->set_operation(module_pb::NETWORK_CONFIG_UPSERT);
                item->set_previous_logical_name(previousName);
                const std::string mode =
                    config.get<"mode">() ? std::string(config.get<"mode">()->view()) : std::string{};
                if (dhcpServer.value_or(false) && mode != "static") {
                    service::common::fail(17003, "启用 DHCP 服务器需要静态 IPv4 地址", 400);
                }
                const std::string device = config.get<"device">()
                    ? std::string(config.get<"device">()->view())
                    : std::string{};
                const std::string ip =
                    config.get<"ip">() ? std::string(config.get<"ip">()->view()) : std::string{};
                const std::string gateway =
                    config.get<"gateway">() ? std::string(config.get<"gateway">()->view()) : std::string{};
                const bool bridge = config.get<"bridge">();
                const auto prefix =
                    static_cast<std::uint32_t>(config.get<"prefixLength">());
                const auto& ports = config.get<"bridgePorts">();
                validateNetworkConfig(name, mode, device, bridge, ports, ip, prefix, gateway, available, devices);
                item->set_mode(mode == "static" ? module_pb::NETWORK_ADDRESS_STATIC : module_pb::NETWORK_ADDRESS_DHCP);
                item->set_bridge(bridge);
                item->set_device(device);
                item->set_name(bridge ? "br-" + name : device);
                if (ports) {
                    for (const auto& port : *ports) {
                        item->add_bridge_ports(port.view());
                    }
                }
                item->set_ip(ip);
                item->set_prefix_length(prefix);
                item->set_gateway(gateway);
                if (dhcpServer.has_value()) {
                    item->set_dhcp_server(*dhcpServer);
                }
            }
        }
        const auto rollbackTimeoutSec = body.get<"rollbackTimeoutSec">();
        if (rollbackTimeoutSec < 30 || rollbackTimeoutSec > 300) {
            service::common::fail(17003, "回滚等待时间必须在 30 - 300 秒之间", 400);
        }
        request.set_rollback_timeout_sec(static_cast<std::uint32_t>(rollbackTimeoutSec));
        co_await createNetworkTaskAndQueue(c, nodeId, taskId, preference ? preference->view() : std::string_view{}, request);
    }

    template <typename Context>
    ruvia::task<void> validateFirmwareTarget(Context& c, std::string_view nodeId) {
        co_await requireNodeAccess(c, nodeId, "manage");
        co_await requireNodeCapability(c, nodeId, "firmwareUpdate", "远程刷写");
    }

    template <typename Context, typename Transaction>
    ruvia::task<module_pb::FirmwareUpdateRequest> createFirmwareTask(Context& c, Transaction& transaction, std::string_view nodeId, std::string_view firmwareId, bool keepSettings) {
        const std::string firmwareIdText(firmwareId);
        ruvia::db_query query;
        auto queryBuilder = transaction.template repository<entities::EdgeFirmwareEntity>().query_builder("firmware");
        queryBuilder.select({ { "sha256", ruvia::db_expr::table_column("firmware", entities::EdgeFirmwareEntity::column_name<"sha256">()) }, { "size_bytes", ruvia::db_expr::table_column("firmware", entities::EdgeFirmwareEntity::column_name<"size_bytes">()) } }).template join<entities::EdgeNodeEntity>(ruvia::db_join_type::inner, "node", ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid)).where(ruvia::db_expr::table_column("firmware", entities::EdgeFirmwareEntity::column_name<"id">()) == ruvia::db_expr::value(firmwareIdText).cast(ruvia::db_data_type::uuid)).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(17001, "固件不存在", 404);
        }
        const auto& row = rows.front();
        const auto taskId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        module_pb::FirmwareUpdateRequest request;
        std::uint8_t bytes[32]{};
        if (!service::common::uuidBytes(taskId, std::span(bytes).first<16>())) {
            service::common::fail(17010, "固件请求 ID 无效", 500);
        }
        const auto requestId = binary(bytes, 16);
        if (ruvia::decode_hex(row[0].template as<std::string_view>().value_or(std::string_view{}), std::as_writable_bytes(std::span(bytes))) != sizeof(bytes)) {
            service::common::fail(17010, "固件摘要无效", 500);
        }
        const auto size = row[1].template as<std::int64_t>().value_or(0);
        if (size <= 0) {
            service::common::fail(17010, "固件请求元数据无效", 500);
        }
        request.set_request_id(requestId);
        request.set_download_url("");
        request.set_sha256(binary(bytes, 32));
        request.set_size_bytes(static_cast<std::uint64_t>(size));
        request.set_keep_settings(keepSettings);
        const std::string json = "{\"firmware_id\":\"" + firmwareIdText + "\"}";
        ruvia::db_query task;
        const std::array<std::string_view, 5> taskColumns{ entities::EdgeTaskEntity::column_name<"id">(), entities::EdgeTaskEntity::column_name<"node_id">(), entities::EdgeTaskEntity::column_name<"task_type">(), entities::EdgeTaskEntity::column_name<"request">(), entities::EdgeTaskEntity::column_name<"created_by">() };
        auto taskBuilder = transaction.template repository<entities::EdgeTaskEntity>().insert_builder();
        ruvia::db_values_builder taskValues(taskColumns);
        taskValues.row({ ruvia::db_expr::value(taskId).cast(Type::uuid), ruvia::db_expr::value(nodeId).cast(Type::uuid), ruvia::db_expr::value("firmware"), ruvia::db_expr::value(json).cast(Type::jsonb), ruvia::db_expr::value(c.userId).cast(Type::uuid) });
        taskBuilder.insert_from(taskColumns, taskValues.query());
        (void)co_await taskBuilder.execute();
        co_return request;
    }

    static ruvia::task<void> lockFirmwareStorage(ruvia::db_transaction& transaction) {
        // 与后台回收使用同一事务锁；同一 Worker 只使用此事务的连接。
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kFirmwareStorageClass, service::message::lock::kFirmwareStorageObject);
    }

    template <typename Transaction>
    static ruvia::task<std::string> findReusableFirmware(Transaction& transaction, std::string_view hash, std::int64_t bytes) {
        ruvia::db_query query;
        auto queryBuilder = transaction.template repository<entities::EdgeFirmwareEntity>().query_builder();
        queryBuilder.select({ { "id", ruvia::db_expr::column(entities::EdgeFirmwareEntity::column_name<"id">()).cast(Type::text) }, { "storage_path", ruvia::db_expr::column(entities::EdgeFirmwareEntity::column_name<"storage_path">()) } }).where(ruvia::db_expr::column(entities::EdgeFirmwareEntity::column_name<"sha256">()) == hash).and_where(ruvia::db_expr::column(entities::EdgeFirmwareEntity::column_name<"size_bytes">()) == bytes).order_by(ruvia::db_expr::column(entities::EdgeFirmwareEntity::column_name<"created_at">()), ruvia::order_direction::desc);
        const auto rows = co_await queryBuilder.get_raw_many();
        for (const auto& row : rows) {
            const std::filesystem::path path(std::string(row[1].template as<std::string_view>().value_or(std::string_view{})));
            std::error_code error;
            if (std::filesystem::is_regular_file(std::filesystem::symlink_status(path, error)) && !error &&
                std::filesystem::file_size(path, error) == static_cast<std::uint64_t>(bytes) && !error) {
                co_return std::string(row[0].template as<std::string_view>().value_or(std::string_view{}));
            }
        }
        co_return std::string{};
    }

    template <typename Context>
    ruvia::task<bool> reuseFirmware(Context& c, std::string_view nodeId, const FirmwareReuseBody& body) {
        co_await validateFirmwareTarget(c, nodeId);
        const auto hash = body.get<"sha256">().view();
        if (!ruvia::is_lower_hex(hash, 64)) {
            service::common::fail(17017, "固件摘要无效", 400);
        }
        const auto request = co_await db(c).in_transaction([this, &c, nodeId, hash, &body](ruvia::db_transaction& transaction) -> ruvia::task<std::optional<module_pb::FirmwareUpdateRequest>> {
            co_await lockFirmwareStorage(transaction);
            const auto id = co_await findReusableFirmware(transaction, hash, body.get<"sizeBytes">());
            if (id.empty()) {
                co_await transaction.rollback();
                co_return std::nullopt;
            }
            co_return co_await createFirmwareTask(c, transaction, nodeId, id, body.get<"keepSettings">());
        });
        if (!request) {
            co_return false;
        }
        co_await service::system::OutboxService::notifyCommitted(c);
        co_await queueControl(c, nodeId, "queue-firmware", *request);
        co_return true;
    }

    template <typename Context>
    ruvia::task<std::filesystem::path> prepareFirmwareUpload(Context& c, std::string_view nodeId) {
        co_await validateFirmwareTarget(c, nodeId);
        const auto configured = c.template worker_state<FirmwareStorageConfig>().directory;
        const auto directory = (co_await ruvia::run_blocking_joined(
                                    c.worker(),
                                    [configured]() -> std::optional<std::filesystem::path> {
                                        std::error_code error;
                                        auto path = std::filesystem::absolute(configured, error);
                                        if (error || (!std::filesystem::create_directories(path, error) && error)) {
                                            return std::nullopt;
                                        }
                                        return path.lexically_normal();
                                    },
                                    { .stop_token_ = c.stop_token() }
                                ))
                                   .take_value();
        if (!directory) {
            service::common::fail(17010, "无法创建固件目录", 500);
        }
        co_return *directory;
    }

    template <typename Context, typename BodyReader, typename RecheckAuth>
    ruvia::task<void> uploadFirmware(
        Context& c,
        std::string_view nodeId,
        const FirmwareUploadBody& configuration,
        BodyReader& reader,
        RecheckAuth recheckAuth
    ) {
        const auto directory = co_await prepareFirmwareUpload(c, nodeId);
        const auto uploadId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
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

    template <typename Context>
    ruvia::task<void> finishFirmwareUpload(Context& c, std::string_view nodeId, const FirmwareUploadBody& body, const std::filesystem::path& uploadedPath, std::string_view hash, std::int64_t bytes) {
        const auto directory = co_await prepareFirmwareUpload(c, nodeId);
        const auto source = uploadedPath.lexically_normal();
        if (source.empty() || source.parent_path() != directory ||
            source.extension() != ".upload" || !ruvia::uuid::try_parse(source.stem().string()) ||
            hash.size() != 64 || bytes != body.get<"sizeBytes">()) {
            service::common::fail(17017, "固件上传尚未完成", 400);
        }
        const bool sizeMatches = (co_await ruvia::run_blocking_joined(
                                      c.worker(),
                                      [source, expected = static_cast<std::uint64_t>(bytes)]() {
                                          std::error_code error;
                                          const auto actual = std::filesystem::file_size(source, error);
                                          return !error && actual == expected;
                                      },
                                      { .stop_token_ = c.stop_token() }
                                  ))
                                     .take_value();
        if (!sizeMatches) {
            service::common::fail(17017, "固件大小校验失败", 400);
        }
        bool stored = false;
        std::exception_ptr failure;
        try {
            const auto request = co_await db(c).in_transaction([this, &c, nodeId, &body, &directory, &source, hash, bytes, &stored](ruvia::db_transaction& transaction) -> ruvia::task<module_pb::FirmwareUpdateRequest> {
                co_await lockFirmwareStorage(transaction);
                auto storageId = co_await findReusableFirmware(transaction, hash, bytes);
                if (storageId.empty()) {
                    storageId = source.stem().string();
                    const auto destination = directory / (storageId + ".bin");
                    const bool renamed = (co_await ruvia::run_blocking_joined(
                                              c.worker(),
                                              [source, destination]() {
                                                  std::error_code error;
                                                  std::filesystem::rename(source, destination, error);
                                                  return !error;
                                              },
                                              { .stop_token_ = c.stop_token() }
                                          ))
                                             .take_value();
                    if (!renamed) {
                        service::common::fail(17014, "无法保存固件文件", 500);
                    }
                    stored = true;
                    // 提交结果不确定时保留文件，由后台在确认无引用且超过保留期后回收。
                    const auto fileName = std::filesystem::path(std::string(body.get<"fileName">().view())).filename().string();
                    const auto storagePath = destination.string();
                    ruvia::db_query query;
                    const std::array<std::string_view, 8> queryColumns{ entities::EdgeFirmwareEntity::column_name<"id">(), entities::EdgeFirmwareEntity::column_name<"version">(), entities::EdgeFirmwareEntity::column_name<"file_name">(), entities::EdgeFirmwareEntity::column_name<"storage_path">(), entities::EdgeFirmwareEntity::column_name<"sha256">(), entities::EdgeFirmwareEntity::column_name<"size_bytes">(), entities::EdgeFirmwareEntity::column_name<"download_token">(), entities::EdgeFirmwareEntity::column_name<"created_by">() };
                    auto queryBuilder = transaction.template repository<entities::EdgeFirmwareEntity>().insert_builder();
                    ruvia::db_values_builder queryValues(queryColumns);
                    queryValues.row({ ruvia::db_expr::value(storageId).cast(Type::uuid), ruvia::db_expr::value(""), ruvia::db_expr::value(fileName), ruvia::db_expr::value(storagePath), ruvia::db_expr::value(hash), ruvia::db_expr::value(bytes).cast(Type::big_int), ruvia::db_expr::value(""), ruvia::db_expr::value(c.userId).cast(Type::uuid) });
                    queryBuilder.insert_from(queryColumns, queryValues.query());
                    (void)co_await queryBuilder.execute();
                }
                co_return co_await createFirmwareTask(c, transaction, nodeId, storageId, body.get<"keepSettings">());
            });
            co_await service::system::OutboxService::notifyCommitted(c);
            stored = true;
            co_await queueControl(c, nodeId, "queue-firmware", request);
        } catch (...) {
            failure = std::current_exception();
        }
        // 新文件落盘或固件任务提交后，回收截止时间可能变化；无论本次上传成败都通知重算。
        if (stored) {
            co_await scheduleFirmwareCleanup(c, "firmware-upload");
        }
        if (failure) {
            std::rethrow_exception(failure);
        }
    }

    // Edge debug WebSocket events. The controller registers these handlers;
    // each runs on the Service Worker that accepted the connection.
    ruvia::task<debug::EventResult> authenticateDebugConnection(debug::EventContext& c, const DebugAuthenticationBody& body);

    ruvia::task<debug::EventResult> openSerial(debug::EventContext& c, const NodeSerialOpenInput& body);

    ruvia::task<debug::EventResult> sendSerialCommand(debug::EventContext& c, const NodeSerialCommandInput& body);

    ruvia::task<debug::EventResult> serialEvents(debug::EventContext& c, const NodeSerialSessionInput& body);

    ruvia::task<debug::EventResult> closeSerial(debug::EventContext& c, const NodeSerialSessionInput& body);

    ruvia::task<debug::EventResult> openTerminal(debug::EventContext& c, const TerminalOpenInput& body);

    ruvia::task<debug::EventResult> terminalEvents(debug::EventContext& c, const TerminalSessionInput& body);

    ruvia::task<debug::EventResult> writeTerminal(debug::EventContext& c, const TerminalWriteInput& body);

    ruvia::task<debug::EventResult> resizeTerminal(debug::EventContext& c, const TerminalResizeInput& body);

    ruvia::task<debug::EventResult> keepTerminalAlive(debug::EventContext& c, const TerminalSessionInput& body);

    ruvia::task<debug::EventResult> acknowledgeTerminalOutput(debug::EventContext& c, const TerminalAckInput& body);

    ruvia::task<debug::EventResult> closeTerminal(debug::EventContext& c, const TerminalSessionInput& body);

    template <typename Fill = void (*)(service::message::serial_debug::Request&)>
    ruvia::task<std::string> serialOperation(debug::EventContext& c, std::string_view nodeId, std::string_view sessionId, std::string_view connectionId, std::string_view operation, Fill fill = [](service::message::serial_debug::Request&) {
    }) {
        if (!ruvia::uuid::try_parse(connectionId) ||
            (!sessionId.empty() && !ruvia::uuid::try_parse(sessionId))) {
            service::common::fail(17021, "串口会话身份无效", 400);
        }
        if (operation == "serial-open") {
            co_await requireNodeAccess(c, nodeId, "control");
        }
        service::message::serial_debug::Request request{};
        request.template set<"nodeId">(nodeId).template set<"userId">(c.userId).template set<"connectionId">(connectionId).template set<"sessionId">(sessionId);
        fill(request);
        co_return co_await service::common::requirePort<service::common::EdgeControlPort>(c, "Edge control port is not registered")
            .executeSerialOperation(c.connection, operation, request);
    }

    template <typename Fill = void (*)(service::message::terminal::Request&)>
    ruvia::task<std::string> terminalOperation(debug::EventContext& c, std::string_view nodeId, std::string_view sessionId, std::string_view connectionId, std::string_view operation, Fill fill = [](service::message::terminal::Request&) {
    }) {
        if (operation == "terminal-open") {
            co_await requireNodeAccess(c, nodeId, "control");
        }
        service::message::terminal::Request request{};
        request.template set<"nodeId">(nodeId).template set<"sessionId">(sessionId).template set<"connectionId">(connectionId).template set<"userId">(c.userId);
        fill(request);
        co_return co_await service::common::requirePort<service::common::EdgeControlPort>(c, "Edge control port is not registered")
            .executeTerminalOperation(c.connection, operation, request);
    }

    static std::int64_t resolveLogsLimit(const LogsQuery& query) noexcept;

    template <typename Context>
    ruvia::task<LogsDto> logSnapshot(Context& c, std::string_view nodeId, const LogsQuery& query) {
        co_await requireNodeAccess(c, nodeId, "read");
        co_await requireNodeCapability(c, nodeId, "logs", "节点日志");
        LogsDto output{};
        ruvia::boxed_array<LogLineDto> lines{};
        auto payload = co_await redis(c).get(service::message::edge::logSnapshotKey(nodeId));
        if (payload) {
            entities::NodeResultRecord snapshot{ std::move(*payload) };
            module_pb::LogResult result;
            if (!result.ParseFromArray(snapshot.protobufBytes.data(), static_cast<int>(snapshot.protobufBytes.size()))) {
                service::common::fail(17026, "节点日志快照解析失败", 502);
            }
            const auto limit = std::clamp<std::int64_t>(resolveLogsLimit(query), 1, kDefaultLogsLimit);
            std::int64_t count = 0;
            for (const auto& line : result.lines()) {
                if (query.get<"level">() && query.get<"level">()->view() != line.level()) {
                    continue;
                }
                if (query.get<"source">() && query.get<"source">()->view() != line.source()) {
                    continue;
                }
                if (count++ >= limit) {
                    break;
                }
                lines.emplace_back().template set<"time">(service::common::utcTimestampFromMilliseconds(line.time_ms())).template set<"level">(line.level()).template set<"source">(line.source()).template set<"message">(line.message()).template set<"detail">(line.detail());
            }
        }
        output.template set<"lines">(std::move(lines));
        co_return output;
    }

    template <typename Context>
    ruvia::task<LogsDto> logs(Context& c, std::string_view nodeId, const LogsQuery& query) {
        co_await requireNodeAccess(c, nodeId, "read");
        co_await requireNodeCapability(c, nodeId, "logs", "节点日志");
        const auto session = co_await redis(c).get(service::message::edge::sessionKey(nodeId));
        if (!session) {
            service::common::fail(17019, "节点当前离线", 409);
        }

        const auto requestId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        module_pb::LogRequest request;
        std::uint8_t bytes[16]{};
        if (!service::common::uuidBytes(requestId, bytes)) {
            service::common::fail(17025, "日志请求 ID 无效", 500);
        }
        request.set_request_id(binary(bytes, sizeof(bytes)));
        const auto limit = resolveLogsLimit(query);
        if (limit < 1 || limit > kDefaultLogsLimit) {
            service::common::fail(17020, "日志条数必须在 1 - 48 之间", 400);
        }
        request.set_limit(static_cast<std::uint32_t>(limit));
        if (query.get<"level">()) {
            const auto level = std::string(query.get<"level">()->view());
            if (level != "debug" && level != "info" && level != "warn" && level != "error") {
                service::common::fail(17020, "日志级别无效", 400);
            }
            request.set_level(level);
        }
        if (query.get<"source">()) {
            const auto sourceValue = std::string(query.get<"source">()->view());
            if (sourceValue.size() > 16) {
                service::common::fail(17020, "日志来源不能超过 16 个字符", 400);
            }
            request.set_source(sourceValue);
        }
        const auto payload = co_await requestNodeResult(c, nodeId, "request-logs", request, service::message::edge::logResultKey(c.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, requestId));
        if (!payload) {
            service::common::fail(17027, "节点日志请求超时", 504);
        }
        module_pb::LogResult result;
        if (!result.ParseFromArray(payload->protobufBytes.data(), static_cast<int>(payload->protobufBytes.size()))) {
            service::common::fail(17026, "节点日志回包解析失败", 502);
        }
        if (!result.success()) {
            service::common::fail(17026, result.message(), 502);
        }
        LogsDto output{};
        ruvia::boxed_array<LogLineDto> lines{};
        for (const auto& line : result.lines()) {
            auto& item = lines.emplace_back();
            item.template set<"time">(service::common::utcTimestampFromMilliseconds(line.time_ms()))
                .template set<"level">(line.level())
                .template set<"source">(line.source())
                .template set<"message">(line.message())
                .template set<"detail">(line.detail());
        }
        output.template set<"lines">(std::move(lines));
        co_return output;
    }

    template <typename Context>
    ruvia::task<ModbusGatewayBody> modbusGateway(Context& c, std::string_view nodeId, const ModbusGatewayBody* settings = nullptr) {
        co_await requireNodeAccess(c, nodeId, settings ? "write" : "read");
        module_pb::ModbusGatewayRequest request;
        if (settings) {
            const auto& name = settings->template get<"interfaceName">();
            if (!isUciSectionName(name)) {
                service::common::fail(17003, "请选择有效的 OpenWrt 逻辑接口", 400);
            }
            const auto unitId = settings->template get<"unitId">();
            if (unitId < 1 || unitId > 247) {
                service::common::fail(17003, "从站 ID 必须在 1 - 247 之间", 400);
            }
            request.mutable_settings()->set_enabled(settings->template get<"enabled">());
            request.mutable_settings()->set_port(static_cast<std::uint32_t>(settings->template get<"port">()));
            request.mutable_settings()->set_interface_name(name.view().data(), name.view().size());
            request.mutable_settings()->set_unit_id(static_cast<std::uint32_t>(unitId));
        }
        const auto result = co_await requestGateway(c, nodeId, request);
        ModbusGatewayBody output{};
        output.template set<"enabled">(result.settings().enabled());
        output.template set<"port">(static_cast<std::int64_t>(result.settings().port()));
        output.template set<"interfaceName">(result.settings().interface_name());
        output.template set<"unitId">(static_cast<std::int64_t>(result.settings().unit_id()));
        co_return output;
    }

    template <typename Context>
    ruvia::task<void> reorderModbusGateway(Context& c, std::string_view nodeId, const ModbusGatewayOrderBody& body) {
        co_await requireNodeAccess(c, nodeId, "write");
        co_await requireNodeCapability(c, nodeId, "modbusGatewayOrder", "Modbus 网关拖拽排序（请升级节点固件）");
        std::uint8_t digest[32]{};
        if (ruvia::decode_hex(body.template get<"expectedDigest">().view(), std::as_writable_bytes(std::span(digest))) != sizeof(digest)) {
            service::common::fail(17020, "映射版本无效", 400);
        }
        std::string addresses;
        std::set<std::int64_t> unique;
        for (const auto& item : body.template get<"addresses">()) {
            const auto address = item;
            if (address < 0 || address > 65520 || address % 10 || !unique.insert(address).second) {
                service::common::fail(17020, "排序地址无效或重复", 400);
            }
            addresses.push_back(static_cast<char>(address >> 8));
            addresses.push_back(static_cast<char>(address & 255));
        }
        module_pb::ModbusGatewayRequest request;
        request.mutable_order()->set_expected_digest(binary(digest, sizeof(digest)));
        request.mutable_order()->set_addresses(addresses);
        const auto result = co_await requestGateway(c, nodeId, request);
        if (!result.order_applied()) {
            service::common::fail(17026, "节点未确认应用寄存器排序，请重新读取映射表", 502);
        }
    }

    template <typename Context>
    ruvia::task<ModbusGatewayPointsDto> modbusGatewayPoints(Context& c, std::string_view nodeId, const ModbusGatewayPointsQuery& query) {
        co_await requireNodeAccess(c, nodeId, "read");
        const auto page = query.template get<"page">();
        const auto pageSize = query.template get<"pageSize">();
        module_pb::ModbusGatewayRequest request;
        request.set_include_points(true);
        request.set_offset(static_cast<std::uint32_t>((page - 1) * pageSize));
        request.set_limit(static_cast<std::uint32_t>(pageSize));
        const auto result = co_await requestGateway(c, nodeId, request);
        if (result.offset() != request.offset() || result.points_size() > pageSize) {
            service::common::fail(17026, "节点映射表分页回包无效", 502);
        }
        ModbusGatewayPointsDto output{};
        ruvia::boxed_array<ModbusGatewayPointDto> rows{};
        for (const auto& point : result.points()) {
            if (point.device_id().size() != 16) {
                service::common::fail(17026, "节点映射表设备身份无效", 502);
            }
            auto& row = rows.emplace_back();
            row.template set<"deviceId">(service::common::uuidText(point.device_id()));
            row.template set<"elementId">(point.element_id());
            row.template set<"name">(point.name());
            row.template set<"unit">(point.unit());
            row.template set<"deviceName">(point.device_name());
            row.template set<"sourceProtocol">(point.source_protocol());
            row.template set<"sourceType">(point.source_type());
            row.template set<"hasMapping">(point.has_mapping());
            row.template set<"state">(point.state());
            row.template set<"value">(point.value());
            row.template set<"byteOrder">(point.byte_order());
            row.template set<"writable">(point.writable());
            row.template set<"sourceAddress">(point.source_address());
            row.template set<"registerType">(point.register_type());
            row.template set<"valueAddress">(static_cast<std::int64_t>(point.value_address()));
            row.template set<"valueWords">(static_cast<std::int64_t>(point.value_words()));
            row.template set<"address">(static_cast<std::int64_t>(point.address()));
            row.template set<"words">(static_cast<std::int64_t>(point.words()));
            row.template set<"valueType">(static_cast<std::int64_t>(point.value_type()));
            row.template set<"quality">(static_cast<std::int64_t>(point.quality()));
            row.template set<"observedAtMs">(static_cast<std::int64_t>(point.observed_at_ms()));
        }
        output.template set<"list">(std::move(rows));
        output.template set<"total">(static_cast<std::int64_t>(result.total()));
        output.template set<"page">(page);
        output.template set<"pageSize">(pageSize);
        output.template set<"mappingDigest">(ruvia::encode_lower_hex(result.mapping_digest()));
        output.template set<"orderSupported">(result.order_supported());
        co_return output;
    }

    template <typename Context>
    ruvia::task<void> setLogLevel(Context& c, std::string_view nodeId, const LogLevelBody& body) {
        co_await requireNodeAccess(c, nodeId, "control");
        co_await requireNodeCapability(c, nodeId, "logs", "节点日志");
        const auto session = co_await redis(c).get(service::message::edge::sessionKey(nodeId));
        if (!session) {
            service::common::fail(17019, "节点当前离线", 409);
        }

        const auto& levelValue = body.get<"level">();
        if (levelValue.view().empty()) {
            service::common::fail(17020, "日志级别不能为空", 400);
        }
        const auto level = std::string(levelValue.view());
        if (level != "silent" && level != "debug" && level != "info" && level != "warn" && level != "error") {
            service::common::fail(17020, "日志级别无效", 400);
        }
        const auto requestId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        module_pb::LogLevelRequest request;
        std::uint8_t bytes[16]{};
        if (!service::common::uuidBytes(requestId, bytes)) {
            service::common::fail(17025, "日志请求 ID 无效", 500);
        }
        request.set_request_id(binary(bytes, sizeof(bytes)));
        request.set_level(level);
        const auto payload = co_await requestNodeResult(c, nodeId, "set-log-level", request, service::message::edge::logLevelResultKey(c.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, requestId));
        if (!payload) {
            service::common::fail(17027, "节点日志等级请求超时", 504);
        }
        module_pb::LogLevelResult result;
        if (!result.ParseFromArray(payload->protobufBytes.data(), static_cast<int>(payload->protobufBytes.size()))) {
            service::common::fail(17026, "节点日志等级回包解析失败", 502);
        }
        if (!result.success()) {
            service::common::fail(17026, result.message(), 502);
        }
        const auto currentLevel = result.level().empty() ? level : result.level();
        const auto withLog = ruvia::pg_expr::jsonb_set(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"status">()), { "log" }, ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"status">()), "log"), ruvia::db_expr::value("{}").cast(ruvia::db_data_type::jsonb) }));
        const auto withLevel = ruvia::pg_expr::jsonb_set(withLog, { "log", "level" }, ruvia::db_expr::call("to_jsonb", { ruvia::db_expr::value(currentLevel).cast(ruvia::db_data_type::text) }));
        auto updateBuilder = db(c).template repository<entities::EdgeNodeEntity>().update_builder();
        updateBuilder.set(entities::EdgeNodeEntity::column<"status">().set(withLevel)).set(entities::EdgeNodeEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid));
        if ((co_await updateBuilder.execute()).affected_rows() > 0) {
            co_await service::system::OutboxService::notifyCommitted(c);
        }
    }

  private:
    using Op = ruvia::db_binary_operator;
    using Unary = ruvia::db_unary_operator;
    using Ids = service::message::live::ChangeSet::Ids;

    template <typename Context>
    static ruvia::task<module_pb::ModbusGatewayResult> requestGateway(Context& c, std::string_view nodeId, module_pb::ModbusGatewayRequest request) {
        const auto capability = ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"capability">());
        auto node = db(c).template repository<entities::EdgeNodeEntity>().query_builder();
        node.select({ { "enrollment_status", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"enrollment_status">()) }, { "gateway", booleanText(ruvia::pg_expr::json_get_text(capability, "modbusGateway")) }, { "config", booleanText(ruvia::pg_expr::json_get_text(capability, "modbusGatewayConfig")) } })
            .where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid))
            .limit(1);
        const auto rows = co_await node.get_raw_many();
        if (rows.empty()) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        if (rows.front()[0].template as<std::string_view>().value_or("") != "approved") {
            service::common::fail(17002, "边缘节点尚未批准注册", 409);
        }
        if (!rows.front()[1].template as<bool>().value_or(false)) {
            service::common::fail(17004, "Modbus 网关远程配置（请升级节点固件）不可用", 409);
        }
        const bool configSupported = rows.front()[2].template as<bool>().value_or(false);
        if (request.has_settings()) {
            if (!configSupported) {
                service::common::fail(17004, "Modbus 网关逻辑接口与从站 ID 配置（请升级节点固件）不可用", 409);
            }
            auto network = db(c).template repository<entities::EdgeNodeNetworkEntity>().query_builder();
            network.select({ { "name", ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"name">()) } })
                .where(ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid))
                .and_where(ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"name">()) == ruvia::db_expr::value(std::string_view(request.settings().interface_name())).cast(Type::text))
                .limit(1);
            if ((co_await network.get_raw_many()).empty()) {
                service::common::fail(17003, "监听接口必须是节点已存在的 OpenWrt 逻辑接口", 400);
            }
        }
        if (!co_await redis(c).get(service::message::edge::sessionKey(nodeId))) {
            service::common::fail(17019, "节点当前离线", 409);
        }
        const auto requestId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        std::uint8_t bytes[16]{};
        if (!service::common::uuidBytes(requestId, bytes)) {
            service::common::fail(17025, "网关请求 ID 无效", 500);
        }
        request.set_request_id(binary(bytes, sizeof(bytes)));
        const auto payload = co_await requestNodeResult(c, nodeId, service::message::edge::kModbusGatewayOperation, request, service::message::edge::modbusGatewayResultKey(c.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, nodeId, requestId));
        if (!payload) {
            service::common::fail(17027, "网关配置请求超时，请重新读取节点配置确认结果", 504);
        }
        module_pb::ModbusGatewayResult result;
        if (!result.ParseFromArray(payload->protobufBytes.data(), static_cast<int>(payload->protobufBytes.size())) || !result.has_settings()) {
            service::common::fail(17026, "网关配置回包解析失败", 502);
        }
        if (!result.success()) {
            service::common::fail(17026, result.message(), 502);
        }
        const auto unitId = result.settings().unit_id();
        if (unitId == 0 && !configSupported) {
            // Legacy firmware has no unit_id field and always listens as Unit ID 1.
            result.mutable_settings()->set_unit_id(1);
        } else if (unitId < 1 || unitId > 247) {
            service::common::fail(17026, "节点返回的 Modbus 网关从站 ID 无效", 502);
        }
        co_return result;
    }

    // Confirm the dedicated reply subscription before sending the request.
    // Lost notifications are recovered from the persisted result, never by
    // issuing the control request twice.
    template <typename Context, typename Request>
    static ruvia::task<std::optional<entities::NodeResultRecord>> requestNodeResult(Context& c, std::string_view nodeId, std::string_view operation, const Request& request, const std::string& key) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        bool requested = false;
        std::optional<entities::NodeResultRecord> result;
        while (!c.stop_token().stop_requested()) {
            const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
            if (remaining.count() <= 0) {
                break;
            }
            auto subscription = redis(c).with_options({ .timeout_ = remaining }).subscription();
            co_await debug::confirmSubscription(subscription, key);
            if (!requested) {
                co_await queueControl(c, nodeId, operation, request);
                requested = true;
            }
            bool disconnected = false;
            for (;;) {
                if (auto payload = co_await redis(c).get(key)) {
                    result.emplace(entities::NodeResultRecord{ std::move(*payload) });
                    break;
                }
                try {
                    const auto event = co_await subscription.read();
                    if (!event) {
                        break;
                    }
                } catch (const ruvia::redis_error& error) {
                    if (error.code() != ruvia::backend_error_code::io_error &&
                        error.code() != ruvia::backend_error_code::timeout) {
                        throw;
                    }
                    LOG_DEBUG << "edge node result subscription interrupted: " << error.what();
                    disconnected = true;
                    break;
                }
            }
            if (result || !disconnected) {
                break;
            }
        }
        if (!c.stop_token().stop_requested()) {
            if (!result) {
                if (auto payload = co_await redis(c).get(key)) {
                    result.emplace(entities::NodeResultRecord{ std::move(*payload) });
                }
            }
            (void)co_await redis(c).del(key);
        }
        co_return result;
    }

    // Terminal input in 4 KiB chunks. Waits for the node's input
    // acknowledgement of each chunk before sending the next one.
    ruvia::task<void> writeTerminalInput(debug::EventContext& c, debug::TerminalSession& session, std::string_view encoded);

    ruvia::task<void> writeTerminalChunk(debug::EventContext& c, debug::TerminalSession& session, const std::string& content, std::uint64_t next);

    ruvia::task<bool> terminalInputAcknowledged(debug::EventContext& c, const debug::TerminalSession& session, std::uint64_t sequence);

    template <typename Body>
    static std::shared_ptr<debug::TerminalSession> terminalSession(debug::EventContext& c, const Body& body) {
        const auto found = c.resources.find("terminal:" + std::string(body.template get<"sessionId">().view()));
        const auto session = found == c.resources.end() ? nullptr : std::dynamic_pointer_cast<debug::TerminalSession>(found->second);
        if (!session || session->owner != c.userId || session->node != body.template get<"id">().view() || session->lifetime.stop_requested()) {
            throw debug::EventError(kTerminalConflictErrorCode, "终端已结束或不属于当前连接");
        }
        c.bindLifetime(session->lifetime);
        return session;
    }

    static std::shared_ptr<debug::SerialSession> serialSession(debug::EventContext& c, std::string_view node, std::string_view id);

    // Closes a resource after its operation failed. A failed close keeps the
    // stopped resource registered so connection cleanup retries it; collector
    // leases bound the remote state after process failure.
    static ruvia::task<void> releaseResource(debug::EventContext& c, const std::string& key, debug::ConnectionResource& resource);

    static std::vector<ruvia::db_expr> uuidList(const Ids& ids);

    template <typename Context, typename Query>
    static ruvia::task<ruvia::boxed_array<EdgeNodeDto>> nodeRows(Context& c, const Query& query) {
        const auto rows = co_await query.get_raw_many();
        ruvia::boxed_array<EdgeNodeDto> nodes{};
        co_await fillNodes(c, nodes, rows);
        co_return nodes;
    }

    using Type = ruvia::db_data_type;

    static constexpr std::int64_t kDhcpServerNetworkConfigVersion = 4;
    // 恢复认领只需覆盖同一进程实例内各 Worker 的启动窗口；过期仅用于清理键。
    static constexpr std::chrono::milliseconds kUploadRecoveryClaimTtl = std::chrono::hours(24);
    // 上传目录锁被占用时重新认领恢复的间隔；共享锁只覆盖创建暂存文件的瞬间。
    static constexpr std::chrono::milliseconds kUploadRecoveryRetry{ 200 };

    template <typename Context>
    static ruvia::task<void> scheduleFirmwareCleanup(Context& c, std::string_view stage) {
        try {
            co_await service::common::requirePort<service::common::EdgeControlPort>(c, "Edge control port is not registered")
                .scheduleFirmwareCleanup(service::common::connectionContext(c));
        } catch (const std::exception& error) {
            // 回收由下一次固件事件或进程重启时重算；调度失败不改变已完成的业务结果。
            LOG_WARN << "edge firmware cleanup schedule failed: stage=" << stage << " error=" << error.what();
        }
    }

    template <typename Context, typename Request>
    static ruvia::task<void> queueControl(Context& context, std::string_view nodeId, std::string_view operation, const Request& request) {
        std::string requestPayload;
        if (!request.SerializeToString(&requestPayload)) {
            service::common::fail(17010, "边缘命令编码失败", 500);
        }
        (void)co_await service::common::requirePort<service::common::EdgeControlPort>(context, "Edge control port is not registered")
            .executeNodeOperation(service::common::connectionContext(context), operation, nodeId, requestPayload);
    }

    template <typename Database>
    static ruvia::task<IoStateDto> loadIoState(Database& database, std::string_view nodeId, const std::optional<std::string>& session, const std::optional<std::string>& storedJson) {
        using Node = entities::EdgeNodeEntity;
        using Binding = service::device::entities::ExternalIoBindingEntity;
        using Device = service::device::entities::DeviceEntity;
        using Task = entities::EdgeTaskEntity;
        using State = entities::IoStateEntity;
        ruvia::db_find_options nodeOptions;
        nodeOptions.where_ = Node::column<"id">() == nodeId;
        const auto node = co_await database.template repository<Node>().find_first(nodeOptions);
        if (!node) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        if (node->template get<"enrollment_status">() != "approved") {
            service::common::fail(17002, "边缘节点尚未批准注册", 409);
        }
        const auto capability = std::move(ruvia::parse_json<CapabilityDto>(node->template get<"capability">())).value();
        const auto stored = storedJson ? std::optional(std::move(ruvia::parse_json<State>(std::string_view(*storedJson))).value()) : std::nullopt;
        const bool ioSupported = capability.template get<"externalIo">() && capability.template get<"externalIo">()->template get<"supported">().value_or(false);
        const bool current = ioSupported && session && stored && stored->template get<"session">().view() == std::string_view(*session);
        service::message::edge::IoSnapshot snapshot{};
        if (stored) {
            snapshot = std::move(ruvia::parse_json<service::message::edge::IoSnapshot>(stored->template get<"snapshot">().view())).value();
        }
        std::map<std::string, std::vector<IoBindingDto>, std::less<>> bindings;
        auto bindingQuery = database.template repository<Binding>().query_builder("b");
        bindingQuery.select({ { "channel", Binding::column<"channel">().with_alias("b").to_expr() }, { "device", sql::text(Binding::column<"device_id">().with_alias("b").to_expr()) }, { "name", Device::column<"name">().with_alias("d").to_expr() }, { "point", sql::text(Binding::column<"point_id">().with_alias("b").to_expr()) } })
            .template join<Device>(ruvia::db_join_type::inner, "d", Device::column<"id">().with_alias("d").to_expr() == Binding::column<"device_id">().with_alias("b").to_expr())
            .where(Binding::column<"node_id">().with_alias("b").to_expr() == ruvia::db_expr::value(nodeId).cast(Type::uuid))
            .and_where(Device::column<"deleted_at">().with_alias("d").to_expr().is_null());
        for (const auto& row : co_await bindingQuery.get_raw_many()) {
            IoBindingDto binding{};
            binding.template set<"deviceId">(row[1].template as<std::string_view>().value_or("")).template set<"deviceName">(row[2].template as<std::string_view>().value_or("")).template set<"pointId">(row[3].template as<std::string_view>().value_or(""));
            bindings[std::string(row[0].template as<std::string_view>().value_or(""))].push_back(std::move(binding));
        }
        ruvia::db_query documents;
        documents.select({ Task::column<"id">().to_expr().as("id"), Task::column<"status">().to_expr().as("status"), ruvia::db_expr(ruvia::pg_expr::json_get_text(Task::column<"request">().to_expr(), "channel")).as("channel"), ruvia::db_expr(ruvia::pg_expr::json_get_text(Task::column<"result">().to_expr(), "message")).as("message"), ruvia::db_expr(ruvia::pg_expr::json_get_text(Task::column<"result">().to_expr(), "writeAckMissing")).as("uncertain"), Task::column<"updated_at">().to_expr().as("updated_at"), ruvia::db_expr((Task::column<"status">() != std::string_view("succeeded") && Task::column<"status">() != std::string_view("failed"))).as("active") })
            .from(Task::table_name())
            .where(Task::column<"node_id">() == nodeId && Task::column<"task_type">() == service::message::edge::kIoTaskType);
        ruvia::pg_query recent;
        const auto taskChannel = ruvia::db_expr::table_column("task", "channel");
        recent.select({ ruvia::db_expr::table_column("task", "id").cast(Type::text), ruvia::db_expr::table_column("task", "status"), ruvia::db_expr(taskChannel), ruvia::db_expr::table_column("task", "message"), ruvia::db_expr::table_column("task", "uncertain") })
            .distinct_on({ taskChannel })
            .from(documents, "task")
            .order_by(taskChannel)
            .add_order_by(ruvia::db_expr::table_column("task", "active"), ruvia::order_direction::desc)
            .add_order_by(ruvia::db_expr::table_column("task", "updated_at"), ruvia::order_direction::desc)
            .add_order_by(ruvia::db_expr::table_column("task", "id"), ruvia::order_direction::desc);
        const auto taskStatement = recent.compile();
        const auto tasks = co_await database.query(taskStatement.sql(), taskStatement.params());
        ruvia::array<IoChannelDto> rows{};
        const ruvia::array<ExternalIoChannelDto> emptyChannels{};
        const auto advertisedChannels = capability.template get<"externalIo">() ? &capability.template get<"externalIo">()->template get<"channels">() : nullptr;
        for (const auto& channel : advertisedChannels && *advertisedChannels ? **advertisedChannels : emptyChannels) {
            const auto name = channel.template get<"channel">()->view();
            service::message::edge::IoChannelState value{};
            value.template set<"channel">(name).template set<"kind">(channel.template get<"kind">()->view()).template set<"available">(channel.template get<"available">().value_or(false)).template set<"controllable">(channel.template get<"controllable">().value_or(false));
            if (stored) {
                for (const auto& item : snapshot.template get<"channels">()) {
                    if (item.template get<"channel">().view() == name && item.template get<"kind">().view() == channel.template get<"kind">()->view()) {
                        value.template set<"available">(channel.template get<"available">().value_or(false) && item.template get<"available">()).template set<"controllable">(channel.template get<"controllable">().value_or(false) && item.template get<"controllable">());
                        if (item.template get<"value">()) {
                            value.template set<"value">(item.template get<"value">()->view());
                        }
                        break;
                    }
                }
            }
            ruvia::array<IoBindingDto> assigned{};
            if (const auto found = bindings.find(name); found != bindings.end()) {
                for (auto& binding : found->second) {
                    assigned.push_back(std::move(binding));
                }
            }
            auto& row = rows.emplace_back();
            row.template set<"state">(std::move(value)).template set<"bindings">(std::move(assigned));
            for (const auto& task : tasks) {
                if (task[2].template as<std::string_view>().value_or("") != name) {
                    continue;
                }
                const auto status = task[1].template as<std::string_view>().value_or("");
                TaskDto taskDto{};
                taskDto.template set<"id">(task[0].template as<std::string_view>().value_or("")).template set<"taskType">(service::message::edge::kIoTaskType).template set<"status">(status).template set<"message">(task[3].template as<std::string_view>().value_or("")).template set<"uncertain">(task[4].template as<std::string_view>().value_or("") == "true");
                if (status != "succeeded" && status != "failed") {
                    row.template set<"pending">(taskDto);
                }
                row.template set<"lastControl">(std::move(taskDto));
            }
        }
        IoStateDto result{};
        result.template set<"online">(session.has_value()).template set<"current">(current).template set<"controlSupported">(ioSupported && capability.template get<"nodeIoControl">().value_or(false)).template set<"channels">(std::move(rows));
        if (stored) {
            result.template set<"observedAtMs">(stored->template get<"observed_at_ms">());
        }
        co_return result;
    }

    static std::string binary(const std::uint8_t* data, std::size_t size);

    static ruvia::db_expr textDefault(const ruvia::db_expr& value, std::string_view fallback = {});

    static ruvia::db_expr nullableText(std::string_view value);

    static ruvia::db_expr booleanText(const ruvia::db_expr& value);

    static ruvia::db_expr safeBigInt(const ruvia::db_expr& value, std::int64_t fallback);

    static ruvia::db_query selectedGroupIds(std::string_view rootId);

    static void applyNodeFilters(auto& target, std::optional<std::string_view> keyword, std::optional<std::string_view> status, std::optional<std::string_view> groupId) {
        std::vector<ruvia::db_expr> predicates;
        if (keyword && !keyword->empty()) {
            const auto pattern = "%" + std::string(*keyword) + "%";
            const auto nodeImei = ruvia::pg_expr::ilike(ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"imei">()), pattern);
            const auto nodeName = ruvia::pg_expr::ilike(textDefault(ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"name">())), pattern);
            const auto groupName = ruvia::pg_expr::ilike(textDefault(ruvia::db_expr::table_column("group_item", entities::EdgeNodeGroupEntity::column_name<"name">())), pattern);
            const auto model = ruvia::pg_expr::ilike(ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"model">()), pattern);
            predicates.emplace_back(nodeImei || nodeName || groupName || model);
        }
        if (status && !status->empty()) {
            predicates.emplace_back(ruvia::db_expr::binary(ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"enrollment_status">()), Op::equal, ruvia::db_expr::value(*status)));
        }
        if (groupId && !groupId->empty()) {
            if (*groupId == "ungrouped") {
                predicates.emplace_back(
                    ruvia::db_expr::unary(Unary::is_null, ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"group_id">()))
                );
            } else {
                const auto groups = selectedGroupIds(*groupId);
                predicates.emplace_back(ruvia::db_expr::binary(ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"group_id">()), Op::in, ruvia::db_expr::subquery(groups)));
            }
        }
        if (predicates.empty()) {
            return;
        }
        auto combined = predicates.front();
        for (std::size_t index = 1; index < predicates.size(); ++index) {
            combined = ruvia::db_expr::binary(combined, Op::and_, predicates[index]);
        }
        target.where(combined.is_true());
    }

    template <typename Context>
    static ruvia::task<void> validateGroupParent(Context& c, std::string_view parentId, std::string_view groupId) {
        if (parentId.empty()) {
            co_return;
        }
        if (parentId == groupId) {
            service::common::fail(17006, "上级分组不能是自身", 409);
        }
        ruvia::db_query parent;
        auto parentBuilder = db(c).template repository<entities::EdgeNodeGroupEntity>().query_builder();
        parentBuilder.select({ { "value0", ruvia::db_expr::value(1).cast(Type::integer) } }).where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()) == ruvia::db_expr::value(parentId).cast(Type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null()).limit(1);
        const auto parentRows = co_await parentBuilder.get_raw_many();
        if (parentRows.empty()) {
            service::common::fail(17001, "上级分组不存在", 404);
        }
        if (!groupId.empty()) {
            ruvia::db_query roots;
            roots.select(ruvia::db_expr::table_column("root", entities::EdgeNodeGroupEntity::column_name<"id">()))
                .from(entities::EdgeNodeGroupEntity::table_name(), "root")
                .where(ruvia::db_expr::table_column("root", entities::EdgeNodeGroupEntity::column_name<"parent_id">()) == ruvia::db_expr::value(groupId).cast(Type::uuid))
                .and_where(ruvia::db_expr::table_column("root", entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null());
            ruvia::db_query descendants;
            descendants.select(ruvia::db_expr::table_column("child", entities::EdgeNodeGroupEntity::column_name<"id">()))
                .from(entities::EdgeNodeGroupEntity::table_name(), "child")
                .join(ruvia::db_join_type::inner, "descendants", "parent", ruvia::db_expr::binary(ruvia::db_expr::table_column("child", entities::EdgeNodeGroupEntity::column_name<"parent_id">()), Op::equal, ruvia::db_expr::table_column("parent", entities::EdgeNodeGroupEntity::column_name<"id">())))
                .and_where(ruvia::db_expr::table_column("child", entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null());
            roots.combine(ruvia::db_set_operation::union_all, descendants);
            ruvia::db_query cycle;
            auto cycleBuilder = db(c).template repository<entities::EdgeNodeGroupEntity>().query_builder("descendants");
            cycleBuilder.with("descendants", roots, { .recursive_ = true }).select({ { "value0", ruvia::db_expr::value(1).cast(Type::integer) } }).from_cte("descendants").where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()) == ruvia::db_expr::value(parentId).cast(Type::uuid)).limit(1);
            const auto cycleRows = co_await cycleBuilder.get_raw_many();
            if (!cycleRows.empty()) {
                service::common::fail(17006, "不能把分组移动到自己的子分组", 409);
            }
        }
    }

    // 最新固件任务横向子查询的派生列名（非实体列）。
    static constexpr std::string_view kProgressPercentColumn = "progress_percent";
    static constexpr std::string_view kDownloadedBytesColumn = "downloaded_bytes";
    static constexpr std::string_view kTotalBytesColumn = "total_bytes";
    static constexpr std::string_view kMessageColumn = "message";
    // jsonb_array_elements_text 返回的派生列名（非实体列）。
    static constexpr std::string_view kBridgePortColumn = "value";

    template <typename Database>
    static auto nodeSelect(Database&& database) {
        const auto nodeId = ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"id">());
        const auto status = ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"status">());
        const auto capability = ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"capability">());
        const auto mobile = ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"mobile">());
        const auto config = ruvia::pg_expr::json_get(status, "config");
        const auto outbox = ruvia::pg_expr::json_get(status, "outbox");
        const auto signal = ruvia::pg_expr::json_get(mobile, "signal");
        const auto vpnCapability = ruvia::pg_expr::json_get(capability, "vpn");
        const auto tcpTraffic = ruvia::pg_expr::json_get(status, "tcpTraffic");
        const auto vpnTraffic = ruvia::pg_expr::json_get(status, "vpnTraffic");

        const auto taskResult = ruvia::db_expr::table_column("task", entities::EdgeTaskEntity::column_name<"result">());
        auto latestBuilder = database.template repository<entities::EdgeTaskEntity>().query_builder("task");
        latestBuilder.select({ { entities::EdgeTaskEntity::column_name<"status">(), ruvia::db_expr::table_column("task", entities::EdgeTaskEntity::column_name<"status">()) }, { kProgressPercentColumn, ruvia::pg_expr::json_get_text(taskResult, "progressPercent") }, { kDownloadedBytesColumn, ruvia::pg_expr::json_get_text(taskResult, "downloadedBytes") }, { kTotalBytesColumn, ruvia::pg_expr::json_get_text(taskResult, "totalBytes") }, { kMessageColumn, ruvia::pg_expr::json_get_text(taskResult, "message") } })
            .where(ruvia::db_expr::table_column("task", entities::EdgeTaskEntity::column_name<"node_id">()) == nodeId)
            .and_where(ruvia::db_expr::table_column("task", entities::EdgeTaskEntity::column_name<"task_type">()) == ruvia::db_expr::value("firmware").cast(Type::text))
            .order_by(ruvia::db_expr::table_column("task", entities::EdgeTaskEntity::column_name<"created_at">()), ruvia::order_direction::desc)
            .limit(1);

        ruvia::db_query vpn;
        const auto vpnNodeId = nodeId;
        const auto virtualCidr = ruvia::db_expr::table_column("route", service::vpn::entities::VpnRouteEntity::column_name<"virtual_cidr">());
        const std::array<ruvia::db_order_term, 1> vpnOrder{ { { virtualCidr, ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };
        vpn.select(ruvia::pg_expr::ordered_aggregate("string_agg", { virtualCidr, ruvia::db_expr::value(",").cast(Type::text) }, vpnOrder))
            .from(service::vpn::entities::VpnRouteEntity::table_name(), "route")
            .join(ruvia::db_join_type::inner, service::vpn::entities::VpnPeerEntity::table_name(), "peer", ruvia::db_expr::binary(ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"id">()), Op::equal, ruvia::db_expr::table_column("route", service::vpn::entities::VpnRouteEntity::column_name<"edge_peer_id">())))
            .where(ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">()) == vpnNodeId)
            .and_where(ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"status">()) == "active")
            .and_where(ruvia::db_expr::table_column("route", service::vpn::entities::VpnRouteEntity::column_name<"enabled">()).is_true())
            .and_where(ruvia::db_expr::table_column("route", service::vpn::entities::VpnRouteEntity::column_name<"status">()) == "active");

        const auto nodeColumn = [](std::string_view name) {
            return ruvia::db_expr::table_column("node", name);
        };
        const auto firmwareColumn = [](std::string_view name) {
            return ruvia::db_expr::table_column("firmware", name);
        };
        auto queryBuilder = database.template repository<entities::EdgeNodeEntity>().query_builder("node");
        ruvia::pg_query_builder(queryBuilder.select({ { "value0", ruvia::db_expr(nodeId).cast(Type::text) }, { "imei", nodeColumn(entities::EdgeNodeEntity::column_name<"imei">()) }, { "name", textDefault(nodeColumn(entities::EdgeNodeEntity::column_name<"name">())) }, { "model", nodeColumn(entities::EdgeNodeEntity::column_name<"model">()) }, { "software_version", nodeColumn(entities::EdgeNodeEntity::column_name<"software_version">()) }, { "hostname", nodeColumn(entities::EdgeNodeEntity::column_name<"hostname">()) }, { "architecture", nodeColumn(entities::EdgeNodeEntity::column_name<"architecture">()) }, { "openwrt_release", nodeColumn(entities::EdgeNodeEntity::column_name<"openwrt_release">()) }, { "enrollment_status", nodeColumn(entities::EdgeNodeEntity::column_name<"enrollment_status">()) }, { "last_seen_at", textDefault(ruvia::db_expr::call("iot_utc_timestamp", { nodeColumn(entities::EdgeNodeEntity::column_name<"last_seen_at">()) })) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { nodeColumn(entities::EdgeNodeEntity::column_name<"created_at">()) }) }, { "value11", safeBigInt(ruvia::pg_expr::json_get_text(config, "activeVersion"), 0) }, { "value12", safeBigInt(ruvia::pg_expr::json_get_text(config, "desiredVersion"), 0) }, { "value13", textDefault(ruvia::pg_expr::json_get_text(config, "state"), "idle") }, { "value14", textDefault(ruvia::pg_expr::json_get_text(config, "message")) }, { "value15", safeBigInt(ruvia::pg_expr::json_get_text(outbox, "records"), 0) }, { "value16", safeBigInt(ruvia::pg_expr::json_get_text(outbox, "bytes"), 0) }, { "value17", textDefault(ruvia::pg_expr::json_get_text(ruvia::pg_expr::json_get(status, "log"), "level"), "info") }, { "value18", booleanText(ruvia::pg_expr::json_get_text(capability, "networkConfig")) }, { "value19", safeBigInt(ruvia::pg_expr::json_get_text(capability, "networkConfigVersion"), 0) }, { "value20", booleanText(ruvia::pg_expr::json_get_text(capability, "firmwareUpdate")) }, { "value21", booleanText(ruvia::pg_expr::json_get_text(capability, "deviceConfig")) }, { "value22", booleanText(ruvia::pg_expr::json_get_text(capability, "modemControl")) }, { "value23", booleanText(ruvia::pg_expr::json_get_text(capability, "terminal")) }, { "value24", booleanText(ruvia::pg_expr::json_get_text(capability, "logs")) }, { "value25", booleanText(ruvia::pg_expr::json_get_text(mobile, "available")) }, { "value26", textDefault(ruvia::pg_expr::json_get_text(mobile, "simState"), "unknown") }, { "value27", textDefault(ruvia::pg_expr::json_get_text(mobile, "iccid")) }, { "value28", safeBigInt(ruvia::pg_expr::json_get_text(signal, "csq"), 99) }, { "value29", safeBigInt(ruvia::pg_expr::json_get_text(signal, "rssiDbm"), -1) }, { "value30", safeBigInt(ruvia::pg_expr::json_get_text(signal, "percent"), 0) }, { "value31", booleanText(ruvia::pg_expr::json_get_text(mobile, "registered")) }, { "value32", safeBigInt(ruvia::pg_expr::json_get_text(mobile, "registrationStatus"), -1) }, { "value33", textDefault(ruvia::pg_expr::json_get_text(mobile, "apn")) }, { "value34", textDefault(ruvia::pg_expr::json_get_text(mobile, "operator")) }, { "value35", booleanText(ruvia::pg_expr::json_get_text(mobile, "connected")) }, { "value36", textDefault(ruvia::pg_expr::json_get_text(mobile, "ipv4")) }, { "status", textDefault(firmwareColumn(entities::EdgeTaskEntity::column_name<"status">())) }, { "value38", safeBigInt(firmwareColumn(kProgressPercentColumn), 0) }, { "value39", safeBigInt(firmwareColumn(kDownloadedBytesColumn), 0) }, { "value40", safeBigInt(firmwareColumn(kTotalBytesColumn), 0) }, { "value41", textDefault(firmwareColumn(kMessageColumn)) }, { "value42", booleanText(ruvia::pg_expr::json_get_text(vpnCapability, "supportsVpn")) }, { "value43", textDefault(ruvia::pg_expr::json_get_text(vpnCapability, "wireguardVersion")) }, { "value44", textDefault(ruvia::pg_expr::json_get_text(vpnCapability, "agentVersion")) }, { "value45", textDefault(ruvia::pg_expr::json_get_text(vpnCapability, "publicKey")) }, { "group_id", textDefault(ruvia::db_expr(nodeColumn(entities::EdgeNodeEntity::column_name<"group_id">())).cast(Type::text)) }, { "value47", textDefault(ruvia::db_expr::table_column("group_item", entities::EdgeNodeGroupEntity::column_name<"name">())) }, { "value48", textDefault(ruvia::db_expr::subquery(vpn)) }, { "value49", booleanText(ruvia::pg_expr::json_get_text(capability, "serialDebug")) }, { "value50", ruvia::pg_expr::json_get_text(tcpTraffic, "uploadBytes") }, { "value51", ruvia::pg_expr::json_get_text(tcpTraffic, "downloadBytes") }, { "value52", ruvia::pg_expr::json_get_text(tcpTraffic, "intervalMs") }, { "value53", ruvia::pg_expr::json_get_text(tcpTraffic, "sampleId") }, { "value54", ruvia::pg_expr::json_get_text(tcpTraffic, "month") }, { "value55", ruvia::pg_expr::json_get_text(tcpTraffic, "monthlyUploadBytes") }, { "value56", ruvia::pg_expr::json_get_text(tcpTraffic, "monthlyDownloadBytes") }, { "value57", ruvia::pg_expr::json_get_text(tcpTraffic, "day") }, { "value58", ruvia::pg_expr::json_get_text(tcpTraffic, "dailyUploadBytes") }, { "value59", ruvia::pg_expr::json_get_text(tcpTraffic, "dailyDownloadBytes") }, { "value60", ruvia::pg_expr::json_get_text(vpnTraffic, "uploadBytes") }, { "value61", ruvia::pg_expr::json_get_text(vpnTraffic, "downloadBytes") }, { "value62", ruvia::pg_expr::json_get_text(vpnTraffic, "intervalMs") }, { "value63", ruvia::pg_expr::json_get_text(vpnTraffic, "sampleId") }, { "value64", ruvia::pg_expr::json_get_text(vpnTraffic, "month") }, { "value65", ruvia::pg_expr::json_get_text(vpnTraffic, "monthlyUploadBytes") }, { "value66", ruvia::pg_expr::json_get_text(vpnTraffic, "monthlyDownloadBytes") }, { "value67", ruvia::pg_expr::json_get_text(vpnTraffic, "day") }, { "value68", ruvia::pg_expr::json_get_text(vpnTraffic, "dailyUploadBytes") }, { "value69", ruvia::pg_expr::json_get_text(vpnTraffic, "dailyDownloadBytes") }, { "value70", ruvia::pg_expr::json_get(capability, "externalIo") }, { "value71", booleanText(ruvia::pg_expr::json_get_text(capability, "nodeIoControl")) }, { "value72", ruvia::pg_expr::json_get(capability, "protocols") }, { "value73", booleanText(ruvia::pg_expr::json_get_text(capability, "modbusGatewayConfig")) }, { "derived_output_types", booleanText(ruvia::pg_expr::json_get_text(capability, "derivedOutputTypes")) }, { "sort_order", nodeColumn(entities::EdgeNodeEntity::column_name<"sort_order">()) } }).template join<entities::EdgeNodeGroupEntity>(ruvia::db_join_type::left, "group_item", (nodeColumn(entities::EdgeNodeEntity::column_name<"group_id">()) == ruvia::db_expr::table_column("group_item", entities::EdgeNodeGroupEntity::column_name<"id">())))).join(ruvia::pg_join_type::left, latestBuilder, "firmware", ruvia::db_expr::value(true).cast(Type::boolean).is_true(), { .lateral_ = true });
        queryBuilder.add_select({ { "managed_network", ruvia::pg_expr::json_get(capability, "managedNetwork") } });
        return queryBuilder;
    }

    template <typename Context, typename Rows>
    static ruvia::task<void> fillNodes(Context& c, ruvia::boxed_array<EdgeNodeDto>& out, const Rows& rows) {
        if (rows.empty()) {
            co_return;
        }
        std::vector<std::string> sessionKeys;
        sessionKeys.reserve(rows.size());
        std::vector<std::string_view> keyViews;
        keyViews.reserve(rows.size());
        for (const auto& row : rows) {
            sessionKeys.push_back(service::message::edge::sessionKey(row[0].template as<std::string_view>().value_or(std::string_view{})));
            keyViews.push_back(sessionKeys.back());
        }
        const auto sessions = co_await redis(c).mget(std::span<const std::string_view>(keyViews));
        for (std::size_t index = 0; index < rows.size(); ++index) {
            auto& node = out.emplace_back();
            const bool sessionOnline = index < sessions.size() && sessions[index].has_value();
            fillNode(node, rows[index], sessionOnline);
        }
    }

    template <typename Row>
    static void fillNode(EdgeNodeDto& node, const Row& row, bool sessionOnline) {
        NodeStatusDto status{};
        ConfigStatusDto config{};
        config.template set<"activeVersion">(row[11].template as<std::int64_t>().value_or(0));
        config.template set<"desiredVersion">(row[12].template as<std::int64_t>().value_or(0));
        config.template set<"state">(row[13].template as<std::string_view>().value_or(std::string_view{}));
        config.template set<"message">(row[14].template as<std::string_view>().value_or(std::string_view{}));
        OutboxStatusDto outbox{};
        outbox.template set<"records">(row[15].template as<std::int64_t>().value_or(0));
        outbox.template set<"bytes">(row[16].template as<std::int64_t>().value_or(0));
        LogStatusDto log{};
        log.template set<"level">(row[17].template as<std::string_view>().value_or(std::string_view{}));
        status.template set<"online">(row[8].template as<std::string_view>().value_or(std::string_view{}) == "approved" && sessionOnline);
        status.template set<"lastSeenAt">(row[9].template as<std::string_view>().value_or(std::string_view{}));
        status.template set<"config">(std::move(config));
        status.template set<"outbox">(std::move(outbox));
        status.template set<"log">(std::move(log));
        if (row[50].template as<std::string_view>() || row[55].template as<std::string_view>() || row[56].template as<std::string_view>() || row[58].template as<std::string_view>() || row[59].template as<std::string_view>()) {
            TcpTrafficDto traffic{};
            if (row[50].template as<std::string_view>()) {
                traffic.template set<"uploadBytes">(*row[50].template as<std::string_view>());
            }
            if (row[51].template as<std::string_view>()) {
                traffic.template set<"downloadBytes">(*row[51].template as<std::string_view>());
            }
            if (row[52].template as<std::string_view>()) {
                traffic.template set<"intervalMs">(*row[52].template as<std::string_view>());
            }
            if (row[53].template as<std::string_view>()) {
                traffic.template set<"sampleId">(*row[53].template as<std::string_view>());
            }
            if (row[54].template as<std::string_view>()) {
                traffic.template set<"month">(*row[54].template as<std::string_view>());
            }
            if (row[55].template as<std::string_view>()) {
                traffic.template set<"monthlyUploadBytes">(*row[55].template as<std::string_view>());
            }
            if (row[56].template as<std::string_view>()) {
                traffic.template set<"monthlyDownloadBytes">(*row[56].template as<std::string_view>());
            }
            if (row[57].template as<std::string_view>()) {
                traffic.template set<"day">(*row[57].template as<std::string_view>());
            }
            if (row[58].template as<std::string_view>()) {
                traffic.template set<"dailyUploadBytes">(*row[58].template as<std::string_view>());
            }
            if (row[59].template as<std::string_view>()) {
                traffic.template set<"dailyDownloadBytes">(*row[59].template as<std::string_view>());
            }
            status.template set<"tcpTraffic">(std::move(traffic));
        }
        if (row[60].template as<std::string_view>() || row[65].template as<std::string_view>() || row[66].template as<std::string_view>() || row[68].template as<std::string_view>() || row[69].template as<std::string_view>()) {
            TcpTrafficDto vpn{};
            if (row[60].template as<std::string_view>()) {
                vpn.template set<"uploadBytes">(*row[60].template as<std::string_view>());
            }
            if (row[61].template as<std::string_view>()) {
                vpn.template set<"downloadBytes">(*row[61].template as<std::string_view>());
            }
            if (row[62].template as<std::string_view>()) {
                vpn.template set<"intervalMs">(*row[62].template as<std::string_view>());
            }
            if (row[63].template as<std::string_view>()) {
                vpn.template set<"sampleId">(*row[63].template as<std::string_view>());
            }
            if (row[64].template as<std::string_view>()) {
                vpn.template set<"month">(*row[64].template as<std::string_view>());
            }
            if (row[65].template as<std::string_view>()) {
                vpn.template set<"monthlyUploadBytes">(*row[65].template as<std::string_view>());
            }
            if (row[66].template as<std::string_view>()) {
                vpn.template set<"monthlyDownloadBytes">(*row[66].template as<std::string_view>());
            }
            if (row[67].template as<std::string_view>()) {
                vpn.template set<"day">(*row[67].template as<std::string_view>());
            }
            if (row[68].template as<std::string_view>()) {
                vpn.template set<"dailyUploadBytes">(*row[68].template as<std::string_view>());
            }
            if (row[69].template as<std::string_view>()) {
                vpn.template set<"dailyDownloadBytes">(*row[69].template as<std::string_view>());
            }
            status.template set<"vpnTraffic">(std::move(vpn));
        }

        CapabilityDto capability{};
        const bool networkConfig = row[18].template as<bool>().value_or(false);
        const auto networkConfigVersion = row[19].template as<std::int64_t>().value_or(0);
        capability.template set<"networkConfig">(networkConfig);
        capability.template set<"networkConfigVersion">(networkConfigVersion);
        if (networkConfig && networkConfigVersion >= service::message::edge::managed_network::kConfigVersion) {
            if (const auto json = row[76].template as<std::string_view>()) {
                auto managed = ruvia::parse_json<service::message::edge::managed_network::Capability>(*json);
                if (managed.has_value()) {
                    capability.template set<"managedNetwork">(std::move(managed).value());
                }
            }
        }
        capability.template set<"firmwareUpdate">(row[20].template as<bool>().value_or(false));
        capability.template set<"deviceConfig">(row[21].template as<bool>().value_or(false));
        capability.template set<"modemControl">(row[22].template as<bool>().value_or(false));
        capability.template set<"terminal">(row[23].template as<bool>().value_or(false));
        capability.template set<"logs">(row[24].template as<bool>().value_or(false));
        capability.template set<"serialDebug">(row[49].template as<bool>().value_or(false));
        VpnCapabilityDto vpn{};
        vpn.template set<"supportsVpn">(row[42].template as<bool>().value_or(false));
        vpn.template set<"wireguardVersion">(row[43].template as<std::string_view>().value_or(std::string_view{}));
        vpn.template set<"agentVersion">(row[44].template as<std::string_view>().value_or(std::string_view{}));
        vpn.template set<"publicKey">(row[45].template as<std::string_view>().value_or(std::string_view{}));
        capability.template set<"vpn">(std::move(vpn));
        capability.template set<"externalIo">(std::move(ruvia::parse_json<ExternalIoCapabilityDto>(row[70].template as<std::string_view>().value_or("{}"))).value());
        capability.template set<"nodeIoControl">(row[71].template as<bool>().value_or(false));
        capability.template set<"protocols">(std::move(ruvia::parse_json<ruvia::array<ruvia::string>>(row[72].template as<std::string_view>().value_or("[]"))).value());
        capability.template set<"modbusGatewayConfig">(row[73].template as<bool>().value_or(false));
        capability.template set<"derivedOutputTypes">(row[74].template as<bool>().value_or(false));

        SignalDto signal{};
        signal.template set<"csq">(row[28].template as<std::int64_t>().value_or(0));
        signal.template set<"rssiDbm">(row[29].template as<std::int64_t>().value_or(0));
        signal.template set<"percent">(row[30].template as<std::int64_t>().value_or(0));
        MobileDto mobile{};
        mobile.template set<"available">(row[25].template as<bool>().value_or(false));
        mobile.template set<"simState">(row[26].template as<std::string_view>().value_or(std::string_view{}));
        mobile.template set<"iccid">(row[27].template as<std::string_view>().value_or(std::string_view{}));
        mobile.template set<"signal">(std::move(signal));
        mobile.template set<"registered">(row[31].template as<bool>().value_or(false));
        mobile.template set<"registrationStatus">(
            row[32].template as<std::int64_t>().value_or(0)
        );
        mobile.template set<"apn">(row[33].template as<std::string_view>().value_or(std::string_view{}));
        mobile.template set<"operatorName">(row[34].template as<std::string_view>().value_or(std::string_view{}));
        mobile.template set<"connected">(row[35].template as<bool>().value_or(false));
        mobile.template set<"ipv4">(row[36].template as<std::string_view>().value_or(std::string_view{}));

        FirmwareStatusDto firmware{};
        firmware.template set<"state">(row[37].template as<std::string_view>().value_or(std::string_view{}));
        firmware.template set<"progressPercent">(
            row[38].template as<std::int64_t>().value_or(0)
        );
        firmware.template set<"downloadedBytes">(
            row[39].template as<std::int64_t>().value_or(0)
        );
        firmware.template set<"totalBytes">(row[40].template as<std::int64_t>().value_or(0));
        firmware.template set<"message">(row[41].template as<std::string_view>().value_or(std::string_view{}));

        node.template set<"id">(row[0].template as<std::string_view>().value_or(std::string_view{}));
        node.template set<"sortOrder">(row[75].template as<std::int64_t>().value_or(0));
        node.template set<"imei">(row[1].template as<std::string_view>().value_or(std::string_view{}));
        node.template set<"name">(row[2].template as<std::string_view>().value_or(std::string_view{}));
        node.template set<"groupId">(row[46].template as<std::string_view>().value_or(std::string_view{}));
        node.template set<"groupName">(row[47].template as<std::string_view>().value_or(std::string_view{}));
        node.template set<"model">(row[3].template as<std::string_view>().value_or(std::string_view{}));
        node.template set<"softwareVersion">(row[4].template as<std::string_view>().value_or(std::string_view{}));
        node.template set<"hostname">(row[5].template as<std::string_view>().value_or(std::string_view{}));
        node.template set<"architecture">(row[6].template as<std::string_view>().value_or(std::string_view{}));
        node.template set<"openwrtRelease">(row[7].template as<std::string_view>().value_or(std::string_view{}));
        node.template set<"enrollmentStatus">(row[8].template as<std::string_view>().value_or(std::string_view{}));
        node.template set<"status">(std::move(status));
        node.template set<"capability">(std::move(capability));
        node.template set<"mobile">(std::move(mobile));
        node.template set<"firmware">(std::move(firmware));
        ruvia::boxed_array<ruvia::string> virtualCidrs{};
        for (const auto& cidr : split(row[48].template as<std::string_view>().value_or(std::string_view{}))) {
            if (!cidr.empty()) {
                virtualCidrs.emplace_back(cidr);
            }
        }
        node.template set<"vpnVirtualCidrs">(std::move(virtualCidrs));
        node.template set<"createdAt">(row[10].template as<std::string_view>().value_or(std::string_view{}));
    }

    static std::vector<std::string_view> split(std::string_view value);

    template <typename Database>
    static auto taskSelect(Database&& database, std::string_view nodeId) {
        const auto result = ruvia::db_expr::table_column("task", entities::EdgeTaskEntity::column_name<"result">());
        auto queryBuilder = database.template repository<entities::EdgeTaskEntity>().query_builder("task");
        queryBuilder.select({ { "id", ruvia::db_expr::table_column("task", entities::EdgeTaskEntity::column_name<"id">()).cast(Type::text) }, { "task_type", ruvia::db_expr::table_column("task", entities::EdgeTaskEntity::column_name<"task_type">()) }, { "status", ruvia::db_expr::table_column("task", entities::EdgeTaskEntity::column_name<"status">()) }, { "value3", textDefault(ruvia::pg_expr::json_get_text(result, "message")) }, { "value4", safeBigInt(ruvia::pg_expr::json_get_text(result, "progressPercent"), 0) }, { "value5", safeBigInt(ruvia::pg_expr::json_get_text(result, "downloadedBytes"), 0) }, { "value6", safeBigInt(ruvia::pg_expr::json_get_text(result, "totalBytes"), 0) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("task", entities::EdgeTaskEntity::column_name<"created_at">()) }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("task", entities::EdgeTaskEntity::column_name<"updated_at">()) }) } }).where(ruvia::db_expr::table_column("task", entities::EdgeTaskEntity::column_name<"node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid)).and_where(ruvia::db_expr::table_column("task", entities::EdgeTaskEntity::column_name<"task_type">()) != ruvia::db_expr::value(service::message::edge::kIoTaskType)).order_by(ruvia::db_expr::table_column("task", entities::EdgeTaskEntity::column_name<"created_at">()), ruvia::order_direction::desc).limit(50);
        return queryBuilder;
    }

    template <typename Context>
    static ruvia::task<ruvia::boxed_array<InterfaceDto>> interfaces(Context& c, std::string_view id) {
        const auto name = ruvia::db_expr::table_column("iface", entities::EdgeNodeInterfaceEntity::column_name<"name">());
        const auto displayName = ruvia::db_expr::table_column("iface", entities::EdgeNodeInterfaceEntity::column_name<"display_name">());
        const auto mac = textDefault(ruvia::db_expr::table_column("iface", entities::EdgeNodeInterfaceEntity::column_name<"mac">()));
        const auto up = ruvia::db_expr::table_column("iface", entities::EdgeNodeInterfaceEntity::column_name<"is_up">());
        const auto bridge = ruvia::db_expr::table_column("iface", entities::EdgeNodeInterfaceEntity::column_name<"is_bridge">());
        const auto ipv4 = textDefault(ruvia::db_expr::table_column("iface", entities::EdgeNodeInterfaceEntity::column_name<"ipv4">()));
        const auto prefixLength = ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("iface", entities::EdgeNodeInterfaceEntity::column_name<"prefix_length">()), ruvia::db_expr::value(0).cast(Type::integer) });
        const auto gateway = textDefault(ruvia::db_expr::table_column("iface", entities::EdgeNodeInterfaceEntity::column_name<"gateway">()));
        const auto bridgePortsJson = ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("iface", entities::EdgeNodeInterfaceEntity::column_name<"bridge_ports">()), ruvia::db_expr::value("[]").cast(Type::jsonb) });
        const auto bridgeValue = ruvia::db_expr::table_column("bridge_value", kBridgePortColumn);
        const std::array<ruvia::db_order_term, 1> bridgeOrder{ { { bridgeValue, ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };
        const auto bridgePorts = ruvia::db_expr::coalesce({ ruvia::pg_expr::ordered_aggregate("string_agg", { bridgeValue, ruvia::db_expr::value(",").cast(Type::text) }, bridgeOrder), ruvia::db_expr::value("").cast(Type::text) });
        auto queryBuilder = db(c).template repository<entities::EdgeNodeInterfaceEntity>().query_builder("iface");

        const std::array<ruvia::pg_source_column, 1> sourceColumns4{ { { .name_ = kBridgePortColumn } } };
        ruvia::pg_query_builder(queryBuilder.select({ { "value0", name }, { "value1", displayName }, { "value2", mac }, { "value3", up }, { "value4", bridge }, { "value5", ipv4 }, { "value6", prefixLength }, { "value7", gateway }, { "value8", bridgePorts } })).join_function(ruvia::pg_join_type::left, ruvia::db_expr::call("jsonb_array_elements_text", { bridgePortsJson }), "bridge_value", ruvia::db_expr::value(true).cast(Type::boolean).is_true(), { .lateral_ = true, .columns_ = sourceColumns4 }).builder().where(ruvia::db_expr::table_column("iface", entities::EdgeNodeInterfaceEntity::column_name<"node_id">()) == ruvia::db_expr::value(id).cast(Type::uuid)).group_by({ name, displayName, mac, up, bridge, ipv4, prefixLength, gateway }).order_by(name);
        const auto rows = co_await queryBuilder.get_raw_many();
        ruvia::boxed_array<InterfaceDto> result{};
        for (const auto& row : rows) {
            auto& item = result.emplace_back();
            ruvia::boxed_array<ruvia::string> ports{};
            for (const auto& port : split(row[8].template as<std::string_view>().value_or(std::string_view{}))) {
                if (!port.empty()) {
                    ports.emplace_back(port);
                }
            }
            item.template set<"name">(row[0].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"displayName">(row[1].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"mac">(row[2].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"up">(row[3].template as<bool>().value_or(false))
                .template set<"bridge">(row[4].template as<bool>().value_or(false))
                .template set<"ipv4">(row[5].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"prefixLength">(row[6].template as<std::int64_t>().value_or(0))
                .template set<"gateway">(row[7].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"bridgePorts">(std::move(ports));
        }
        co_return result;
    }

    template <typename Context>
    static ruvia::task<ruvia::boxed_array<NetworkDto>> networks(Context& c, std::string_view id, bool supportsDhcpServer) {
        const auto name = ruvia::db_expr::table_column("network", entities::EdgeNodeNetworkEntity::column_name<"name">());
        const auto mode = ruvia::db_expr::table_column("network", entities::EdgeNodeNetworkEntity::column_name<"address_mode">());
        const auto device = ruvia::db_expr::table_column("network", entities::EdgeNodeNetworkEntity::column_name<"device">());
        const auto up = ruvia::db_expr::table_column("network", entities::EdgeNodeNetworkEntity::column_name<"is_up">());
        const auto bridge = ruvia::db_expr::table_column("network", entities::EdgeNodeNetworkEntity::column_name<"is_bridge">());
        const auto ipv4 = textDefault(ruvia::db_expr::table_column("network", entities::EdgeNodeNetworkEntity::column_name<"ipv4">()));
        const auto prefixLength = ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("network", entities::EdgeNodeNetworkEntity::column_name<"prefix_length">()), ruvia::db_expr::value(0).cast(Type::integer) });
        const auto gateway = textDefault(ruvia::db_expr::table_column("network", entities::EdgeNodeNetworkEntity::column_name<"gateway">()));
        const auto dhcpServer = ruvia::db_expr::table_column("network", entities::EdgeNodeNetworkEntity::column_name<"dhcp_server">());
        const auto bridgePortsJson = ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("network", entities::EdgeNodeNetworkEntity::column_name<"bridge_ports">()), ruvia::db_expr::value("[]").cast(Type::jsonb) });
        const auto bridgeValue = ruvia::db_expr::table_column("bridge_value", kBridgePortColumn);
        const std::array<ruvia::db_order_term, 1> bridgeOrder{ { { bridgeValue, ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };
        const auto bridgePorts = ruvia::db_expr::coalesce({ ruvia::pg_expr::ordered_aggregate("string_agg", { bridgeValue, ruvia::db_expr::value(",").cast(Type::text) }, bridgeOrder), ruvia::db_expr::value("").cast(Type::text) });
        auto queryBuilder = db(c).template repository<entities::EdgeNodeNetworkEntity>().query_builder("network");

        const std::array<ruvia::pg_source_column, 1> sourceColumns5{ { { .name_ = kBridgePortColumn } } };
        ruvia::pg_query_builder(queryBuilder.select({ { "value0", name }, { "value1", mode }, { "value2", device }, { "value3", up }, { "value4", bridge }, { "value5", ipv4 }, { "value6", prefixLength }, { "value7", gateway }, { "value8", bridgePorts }, { "dhcp_server", dhcpServer } }))
            .join_function(ruvia::pg_join_type::left, ruvia::db_expr::call("jsonb_array_elements_text", { bridgePortsJson }), "bridge_value", ruvia::db_expr::value(true).cast(Type::boolean).is_true(), { .lateral_ = true, .columns_ = sourceColumns5 })
            .builder()
            .where(ruvia::db_expr::table_column("network", entities::EdgeNodeNetworkEntity::column_name<"node_id">()) == ruvia::db_expr::value(id).cast(Type::uuid))
            .group_by({ name, mode, device, up, bridge, ipv4, prefixLength, gateway, dhcpServer })
            .order_by(name);
        const auto rows = co_await queryBuilder.get_raw_many();
        ruvia::boxed_array<NetworkDto> result{};
        for (const auto& row : rows) {
            auto& item = result.emplace_back();
            ruvia::boxed_array<ruvia::string> ports{};
            for (const auto& port : split(row[8].template as<std::string_view>().value_or(std::string_view{}))) {
                if (!port.empty()) {
                    ports.emplace_back(port);
                }
            }
            item.template set<"name">(row[0].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"mode">(row[1].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"device">(row[2].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"up">(row[3].template as<bool>().value_or(false))
                .template set<"bridge">(row[4].template as<bool>().value_or(false))
                .template set<"ipv4">(row[5].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"prefixLength">(row[6].template as<std::int64_t>().value_or(0))
                .template set<"gateway">(row[7].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"bridgePorts">(std::move(ports));
            if (supportsDhcpServer) {
                if (const auto enabled = row[9].template as<bool>()) {
                    item.template set<"dhcpServer">(*enabled);
                }
            }
        }
        co_return result;
    }

    template <typename Context>
    static ruvia::task<ruvia::boxed_array<SerialDto>> serialPorts(Context& c, std::string_view id) {
        ruvia::db_query query;
        auto queryBuilder = db(c).template repository<entities::EdgeNodeSerialEntity>().query_builder();
        queryBuilder.select({ { "path", ruvia::db_expr::column(entities::EdgeNodeSerialEntity::column_name<"path">()) }, { "display_name", ruvia::db_expr::column(entities::EdgeNodeSerialEntity::column_name<"display_name">()) }, { "available", ruvia::db_expr::column(entities::EdgeNodeSerialEntity::column_name<"available">()) }, { "rs485", ruvia::db_expr::column(entities::EdgeNodeSerialEntity::column_name<"rs485">()) } }).where(ruvia::db_expr::column(entities::EdgeNodeSerialEntity::column_name<"node_id">()) == ruvia::db_expr::value(id).cast(Type::uuid)).order_by(ruvia::db_expr::column(entities::EdgeNodeSerialEntity::column_name<"path">()));
        const auto rows = co_await queryBuilder.get_raw_many();
        ruvia::boxed_array<SerialDto> result{};
        for (const auto& row : rows) {
            auto& item = result.emplace_back();
            item.template set<"path">(row[0].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"displayName">(row[1].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"available">(row[2].template as<bool>().value_or(false))
                .template set<"rs485">(row[3].template as<bool>().value_or(false));
        }
        co_return result;
    }

    template <typename Context>
    static ruvia::task<ruvia::boxed_array<TaskDto>> tasks(Context& c, std::string_view id) {
        const auto rows = co_await taskSelect(db(c), id).get_raw_many();
        ruvia::boxed_array<TaskDto> result{};
        for (const auto& row : rows) {
            auto& item = result.emplace_back();
            item.template set<"id">(row[0].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"taskType">(row[1].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"status">(row[2].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"message">(row[3].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"progressPercent">(row[4].template as<std::int64_t>().value_or(0))
                .template set<"downloadedBytes">(row[5].template as<std::int64_t>().value_or(0))
                .template set<"totalBytes">(row[6].template as<std::int64_t>().value_or(0))
                .template set<"createdAt">(row[7].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"updatedAt">(row[8].template as<std::string_view>().value_or(std::string_view{}));
        }
        co_return result;
    }

    static bool ipv4(std::string_view input, std::uint32_t& output);

    static void validateStaticNetwork(std::string_view ipText, std::uint32_t prefix, std::string_view gatewayText);

    template <typename Context>
    static ruvia::task<std::unordered_set<std::string>>
    manageableInterfaces(Context& c, std::string_view nodeId) {
        ruvia::db_query query;
        auto queryBuilder = db(c).template repository<entities::EdgeNodeInterfaceEntity>().query_builder();
        queryBuilder.select({ { "name", ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"name">()) } }).where(ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"name">()) != ruvia::db_expr::value("lo").cast(Type::text)).and_where(ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"is_bridge">()).is_false());
        const auto rows = co_await queryBuilder.get_raw_many();
        std::unordered_set<std::string> result;
        for (const auto& row : rows) {
            result.emplace(row[0].template as<std::string_view>().value_or(std::string_view{}));
        }
        co_return result;
    }

    template <typename Ports>
    static void validateNetworkConfig(std::string_view name, std::string_view mode, std::string_view device, bool bridge, const Ports& ports, std::string_view ip, std::uint32_t prefix, std::string_view gateway, const std::unordered_set<std::string>& available, std::unordered_set<std::string>& selected) {
        if (name.size() > 15 || (bridge && name.size() > 12)) {
            service::common::fail(
                17003,
                bridge ? "网桥逻辑名称不能超过 12 个字符"
                       : "逻辑接口名称不能超过 15 个字符",
                400
            );
        }
        if (mode != "dhcp" && mode != "static") {
            service::common::fail(17003, "地址模式只支持 DHCP 或静态 IPv4", 400);
        }

        const auto useDevice = [&](std::string_view value) {
            const std::string text(value);
            if (!available.contains(text)) {
                service::common::fail(
                    17003,
                    "网卡 " + text + " 不可管理、未上报或属于受保护的 4G 上联",
                    400
                );
            }
            if (!selected.emplace(text).second) {
                service::common::fail(17003, "网卡 " + text + " 在同一请求中被重复占用", 400);
            }
        };

        if (bridge) {
            if (!device.empty()) {
                service::common::fail(17003, "网桥不能同时指定单一设备", 400);
            }
            if (!ports || ports->empty()) {
                service::common::fail(17003, "网桥至少需要一个成员网卡", 400);
            }
            for (const auto& port : *ports) {
                useDevice(port.view());
            }
        } else {
            if (device.empty()) {
                service::common::fail(17003, "非网桥接口必须选择一个网卡", 400);
            }
            if (ports && !ports->empty()) {
                service::common::fail(17003, "非网桥接口不能配置网桥成员", 400);
            }
            useDevice(device);
        }

        if (mode == "static") {
            validateStaticNetwork(ip, prefix, gateway);
        } else if (!ip.empty() || prefix != 0 || !gateway.empty()) {
            service::common::fail(17003, "DHCP 接口不能携带静态 IPv4 配置", 400);
        }
    }

    template <typename Context>
    static ruvia::task<std::int64_t> requireNetworkManagement(
        Context& c,
        std::string_view nodeId,
        bool requireUplink,
        bool requireSwitch
    ) {
        const auto capability = ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"capability">());
        auto queryBuilder = db(c).template repository<entities::EdgeNodeEntity>().query_builder();
        queryBuilder.select({ { "enrollment_status", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"enrollment_status">()) }, { "value1", booleanText(ruvia::pg_expr::json_get_text(capability, "networkConfig")) }, { "value2", safeBigInt(ruvia::pg_expr::json_get_text(capability, "networkConfigVersion"), 0) } }).where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid)).limit(1);
        if (requireUplink || requireSwitch) {
            queryBuilder.add_select({ { "managed_network", ruvia::pg_expr::json_get(capability, "managedNetwork") } });
        }
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        if (rows.front()[0].template as<std::string_view>().value_or(std::string_view{}) != "approved") {
            service::common::fail(17002, "边缘节点尚未批准注册", 409);
        }
        if (!rows.front()[1].template as<bool>().value_or(false)) {
            service::common::fail(17004, "网络配置不可用", 409);
        }
        const auto version = rows.front()[2].template as<std::int64_t>().value_or(0);
        if (version < 3) {
            service::common::fail(17004, "节点代理版本过旧，请先升级后再管理网络", 409);
        }
        if (requireUplink || requireSwitch) {
            if (version < service::message::edge::managed_network::kConfigVersion) {
                service::common::fail(17004, "节点代理版本过旧，请先升级后再使用网络预设", 409);
            }
            const auto managed = ruvia::parse_json<service::message::edge::managed_network::Capability>(rows.front()[3].template as<std::string_view>().value_or("{}"));
            if (requireUplink && (!managed.has_value() || !managed.value().template get<"uplinkPreference">())) {
                service::common::fail(17004, "节点未报告上行优先级支持", 409);
            }
            if (requireSwitch && (!managed.has_value() || managed.value().template get<"switchPorts">().empty())) {
                service::common::fail(17004, "节点未报告可用于交换机模式的端口", 409);
            }
        }
        co_return version;
    }

    template <typename Context, typename Builder>
    static ruvia::task<void> applyEdgeNodeScope(Context& c, Builder& builder) {
        if (c.userId.empty()) {
            co_return;
        }
        const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        if (actor.superadmin) {
            co_return;
        }
        const auto pendingMatch = ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"enrollment_status">()) == "pending";
        const auto approverMatch = ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"approved_by">()) == ruvia::db_expr::value(actor.userId).cast(Type::uuid);
        const auto grantMatch = ruvia::db_expr::binary(
                                    ruvia::db_expr::table_column("node", entities::EdgeNodeEntity::column_name<"id">()).cast(Type::text),
                                    Op::in,
                                    ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(actor, "edge_node", "read"))
        )
                                    .is_true();
        builder.and_where((pendingMatch || approverMatch) || grantMatch);
    }

    template <typename Context>
    static ruvia::task<void> requireNodeAccess(Context& c, std::string_view nodeId, std::string_view requiredAction) {
        if (!ruvia::uuid::try_parse(nodeId)) {
            service::common::fail(kNotFoundErrorCode, "边缘节点不存在", 404);
        }
        if (c.userId.empty()) {
            co_return;
        }
        auto nodeBuilder = db(c).template repository<entities::EdgeNodeEntity>().query_builder();
        nodeBuilder.select({
                               { "enrollment_status", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"enrollment_status">()) },
                               { "approved_by", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"approved_by">()).cast(Type::text) },
                           })
            .where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid))
            .limit(1);
        const auto rows = co_await nodeBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(kNotFoundErrorCode, "边缘节点不存在", 404);
        }
        const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        if (actor.superadmin) {
            co_return;
        }
        const auto status = rows.front()[0].template as<std::string_view>().value_or(std::string_view{});
        const auto approvedBy = rows.front()[1].template as<std::string_view>().value_or(std::string_view{});
        if ((requiredAction == "read" && status == "pending") ||
            (!approvedBy.empty() && approvedBy == actor.userId) ||
            co_await service::auth::ResourceAcl::hasAccess(c, actor, "edge_node", nodeId, requiredAction)) {
            co_return;
        }
        service::common::fail(kPermissionDeniedErrorCode, "没有边缘节点操作权限", 403);
    }

    template <typename Context>
    static ruvia::task<void> requireNodeCapability(Context& c, std::string_view nodeId, std::string_view key, std::string_view feature) {
        auto queryBuilder = db(c).template repository<entities::EdgeNodeEntity>().query_builder();
        queryBuilder.select({ { "enrollment_status", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"enrollment_status">()) }, { "capability", booleanText(ruvia::pg_expr::json_get_text(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"capability">()), key)) } }).where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid)).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        if (rows.front()[0].template as<std::string_view>().value_or(std::string_view{}) != "approved") {
            service::common::fail(17002, "边缘节点尚未批准注册", 409);
        }
        if (!rows.front()[1].template as<bool>().value_or(false)) {
            service::common::fail(17004, std::string(feature) + "不可用", 409);
        }
    }

    template <typename Context>
    static ruvia::task<void>
    createNetworkTaskAndQueue(Context& c, std::string_view nodeId, std::string_view taskId, std::string_view uplinkPreference, const module_pb::NetworkConfigRequest& request) {
        using service::common::database::boolean;
        using service::common::database::text;
        std::array<ruvia::db_expr, 6> fields{
            text("interfaceCount"),
            ruvia::db_expr::value(request.interfaces_size()).cast(Type::big_int),
        };
        std::size_t fieldCount = 2;
        if (!uplinkPreference.empty()) {
            fields[fieldCount++] = text("uplinkPreference");
            fields[fieldCount++] = text(uplinkPreference);
        }
        if (request.switch_mode()) {
            fields[fieldCount++] = text("switchMode");
            fields[fieldCount++] = boolean(true);
        }
        const auto requestJson = ruvia::pg_expr::jsonb_build_object(std::span(fields).first(fieldCount));
        const std::array<std::string_view, 5> queryColumns{ entities::EdgeTaskEntity::column_name<"id">(), entities::EdgeTaskEntity::column_name<"node_id">(), entities::EdgeTaskEntity::column_name<"task_type">(), entities::EdgeTaskEntity::column_name<"request">(), entities::EdgeTaskEntity::column_name<"created_by">() };
        auto queryBuilder = db(c).template repository<entities::EdgeTaskEntity>().insert_builder();
        ruvia::db_values_builder queryValues(queryColumns);
        queryValues.row({ ruvia::db_expr::value(taskId).cast(Type::uuid), ruvia::db_expr::value(nodeId).cast(Type::uuid), ruvia::db_expr::value("network"), requestJson, ruvia::db_expr::value(c.userId).cast(Type::uuid) });
        queryBuilder.insert_from(queryColumns, queryValues.query());
        (void)co_await queryBuilder.execute();
        co_await service::system::OutboxService::notifyCommitted(c);
        co_await queueControl(c, nodeId, "queue-network", request);
    }
};

namespace debug {

inline ruvia::task<void> TerminalSession::close(EventContext& c) {
    (void)co_await EdgeService::instance().terminalOperation(c, node, id, connection, "terminal-close");
}

inline ruvia::task<void> SerialSession::close(EventContext& c) {
    (void)co_await EdgeService::instance().serialOperation(c, node, id, connection, "serial-close");
}

} // namespace debug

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

    ruvia::task<void> awaitTopic(ruvia::redis_subscription& notification, std::string_view topic, ruvia::stop_token stop);

    ruvia::task<void> closeResources(std::string_view retainedOwner);

    ruvia::task<void> watchResourceAuthorization(ruvia::redis_subscription& notification);

    ruvia::task<void> watchTokenExpiry();

    ruvia::upgraded_context& context_;
    ruvia::websocket& socket_;
    ruvia::worker_signal writeFinished_;
    ruvia::task_scope tasks_;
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
