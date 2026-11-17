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
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <openssl/evp.h>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>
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

#include <context.h>
#include <db_query.h>
#include <db_repository.h>
#include <model.h>
#include <redis_executor.h>
#include <task_scope.h>
#include <websocket.h>
#include <worker_timer.h>

#include "service/common/database.h"
#include "service/common/http.h"
#include "service/common/message.h"
#include "service/common/timestamp.h"
#include "service/common/uuid.h"
#include "service/common/worker.h"
#include "service/middleware/auth.h"
#include "service/middleware/request_context.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/edge_node/edge_node.types.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/modules/vpn/vpn.entity.h"
#include "service/modules/vpn/vpn.service.h"
#include "service/utils/base64.h"
#include "service/utils/crypto.h"
#include "service/utils/json.h"
#include "service/utils/log.h"
#include "service/utils/number.h"
#include "service/utils/rpc_client.h"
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

// Each invocation owns its allocation arena. Connection resources are borrowed
// only on the accepting Worker; event arguments never mutate its HTTP request.
class EventContext final : public service::middleware::RequestContext {
  public:
    EventContext(ruvia::context& connection, SessionIdentity& identity, const Request& request, ruvia::stop_token cancellation, ConnectionResources& resources, std::any& state)
        : RequestContext(connection, {}, std::move(cancellation)), connection(connection), identity(identity), request(request), resources(resources), state(state) {}

    ruvia::context& connection;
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
    const auto body = std::move(parsed).take_value();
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
namespace db = service::common::database;

// 请求独占的固件暂存文件。业务登记把完成的文件改名为最终文件；其余退出路径删除暂存字节。
class FirmwareUpload final {
    class StagedFileLock final {
      public:
        StagedFileLock(const std::filesystem::path& path, bool create) : path_(path), created_(create) {
#ifdef _WIN32
            handle_ = CreateFileW(path.c_str(), GENERIC_READ | GENERIC_WRITE, FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr, create ? CREATE_NEW : OPEN_EXISTING, FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
            if (handle_ == INVALID_HANDLE_VALUE) {
                const auto error = GetLastError();
                if (!create && (error == ERROR_FILE_NOT_FOUND || error == ERROR_SHARING_VIOLATION || error == ERROR_ACCESS_DENIED)) {
                    return;
                }
                throw std::system_error(error, std::system_category(), "open staged upload");
            }
            BY_HANDLE_FILE_INFORMATION info{};
            if (!GetFileInformationByHandle(handle_, &info) || (info.dwFileAttributes & (FILE_ATTRIBUTE_REPARSE_POINT | FILE_ATTRIBUTE_DIRECTORY))) {
                CloseHandle(handle_);
                handle_ = INVALID_HANDLE_VALUE;
                return;
            }
            // Reserve a byte beyond all supported upload sizes; regular writes use another handle.
            overlap_.Offset = 0xfffffffe;
            overlap_.OffsetHigh = 0xffffffff;
            locked_ = LockFileEx(handle_, LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &overlap_) != 0;
#else
            descriptor_ = ::open(path.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW | (create ? O_CREAT | O_EXCL : 0), 0600);
            if (descriptor_ < 0) {
                if (!create && (errno == ENOENT || errno == ELOOP)) {
                    return;
                }
                throw std::system_error(errno, std::generic_category(), "open staged upload");
            }
            struct stat status{};
            locked_ = ::fstat(descriptor_, &status) == 0 && S_ISREG(status.st_mode) && ::flock(descriptor_, LOCK_EX | LOCK_NB) == 0;
#endif
            if (create && !locked_) {
                release();
                std::error_code ignored;
                std::filesystem::remove(path_, ignored);
                throw std::runtime_error("Cannot lock staged upload");
            }
        }

        ~StagedFileLock() {
            if (created_ && locked_) {
                std::error_code ignored;
                std::filesystem::remove(path_, ignored);
            }
            release();
        }

        bool locked() const { return locked_; }

        StagedFileLock(const StagedFileLock&) = delete;
        StagedFileLock& operator=(const StagedFileLock&) = delete;

      private:
        void release() noexcept {
#ifdef _WIN32
            if (handle_ != INVALID_HANDLE_VALUE) {
                CloseHandle(handle_);
                handle_ = INVALID_HANDLE_VALUE;
            }
#else
            if (descriptor_ >= 0) {
                ::close(descriptor_);
                descriptor_ = -1;
            }
#endif
            locked_ = false;
        }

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

        DirectoryLock(const std::filesystem::path& directory, Mode mode) {
            const auto path = directory / ".upload-recovery.lock";
#ifdef _WIN32
            handle_ = CreateFileW(path.c_str(), GENERIC_READ | GENERIC_WRITE, FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr, OPEN_ALWAYS, FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
            if (handle_ == INVALID_HANDLE_VALUE) {
                throw std::system_error(GetLastError(), std::system_category(), "open upload directory lock");
            }
            BY_HANDLE_FILE_INFORMATION info{};
            if (!GetFileInformationByHandle(handle_, &info) || (info.dwFileAttributes & (FILE_ATTRIBUTE_REPARSE_POINT | FILE_ATTRIBUTE_DIRECTORY))) {
                release();
                throw std::runtime_error("Upload directory lock is not a regular file");
            }
            OVERLAPPED overlap{};
            const DWORD flags = mode == Mode::ExclusiveTry ? LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY : 0;
            if (LockFileEx(handle_, flags, 0, 1, 0, &overlap)) {
                locked_ = true;
                return;
            }
            const auto error = GetLastError();
            release();
            if (mode == Mode::ExclusiveTry && error == ERROR_LOCK_VIOLATION) {
                return;
            }
            throw std::system_error(error, std::system_category(), "lock upload directory");
#else
            descriptor_ = ::open(path.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW | O_CREAT, 0600);
            if (descriptor_ < 0) {
                throw std::system_error(errno, std::generic_category(), "open upload directory lock");
            }
            struct stat status{};
            if (::fstat(descriptor_, &status) != 0 || !S_ISREG(status.st_mode)) {
                release();
                throw std::runtime_error("Upload directory lock is not a regular file");
            }
            const int operation = mode == Mode::ExclusiveTry ? LOCK_EX | LOCK_NB : LOCK_SH;
            int result{};
            do {
                result = ::flock(descriptor_, operation);
            } while (result != 0 && errno == EINTR);
            if (result == 0) {
                locked_ = true;
                return;
            }
            const auto error = errno;
            release();
            if (mode == Mode::ExclusiveTry && error == EWOULDBLOCK) {
                return;
            }
            throw std::system_error(error, std::generic_category(), "lock upload directory");
#endif
        }

        ~DirectoryLock() { release(); }

        DirectoryLock(const DirectoryLock&) = delete;
        DirectoryLock& operator=(const DirectoryLock&) = delete;

        bool locked() const { return locked_; }

      private:
        void release() noexcept {
#ifdef _WIN32
            if (handle_ != INVALID_HANDLE_VALUE) {
                CloseHandle(handle_);
                handle_ = INVALID_HANDLE_VALUE;
            }
#else
            if (descriptor_ >= 0) {
                ::close(descriptor_);
                descriptor_ = -1;
            }
#endif
        }

        bool locked_{};
#ifdef _WIN32
        HANDLE handle_{ INVALID_HANDLE_VALUE };
#else
        int descriptor_{ -1 };
#endif
    };

    // 删除中断上传遗留的暂存文件；内核文件锁排除仍在写入的上传（含其他进程），异常退出后锁自动释放。
    // 目录排他锁被占用（并发上传正在创建或另一恢复进行中）时返回 nullopt，表示本轮未执行；重复执行幂等。
    static std::optional<std::size_t> recoverAbandoned(const std::filesystem::path& directory) {
        std::error_code error;
        if (!std::filesystem::exists(directory, error)) {
            if (error) {
                throw std::filesystem::filesystem_error("inspect upload directory", directory, error);
            }
            return std::size_t{ 0 };
        }
        DirectoryLock directoryClaim(directory, DirectoryLock::Mode::ExclusiveTry);
        if (!directoryClaim.locked()) {
            return std::nullopt;
        }
        std::size_t removed{};
        for (const auto& entry : std::filesystem::directory_iterator(directory)) {
            const auto path = entry.path();
            if (path.extension() != ".upload" || !service::common::isUuid(path.stem().string())) {
                continue;
            }
            const auto status = entry.symlink_status(error);
            if (error == std::errc::no_such_file_or_directory) {
                error.clear();
                continue;
            }
            if (error) {
                throw std::filesystem::filesystem_error("inspect staged upload", path, error);
            }
            if (!std::filesystem::is_regular_file(status)) {
                continue;
            }
            StagedFileLock claim(path, false);
            if (!claim.locked()) {
                continue;
            }
            if (std::filesystem::remove(path, error)) {
                ++removed;
            } else if (error && error != std::errc::no_such_file_or_directory) {
                throw std::filesystem::filesystem_error("remove abandoned upload", path, error);
            }
        }
        return removed;
    }

    FirmwareUpload(std::string id, std::filesystem::path directory, std::uint64_t size)
        : id(std::move(id)), path(std::move(directory) / (this->id + ".upload")), size(size), digest_(EVP_MD_CTX_new(), &EVP_MD_CTX_free) {
        if (size == 0 || size > kMaxBytes) {
            throw std::invalid_argument("Invalid upload size");
        }
        if (!digest_ || EVP_DigestInit_ex(digest_.get(), EVP_sha256(), nullptr) != 1) {
            throw std::runtime_error("Cannot initialize upload digest");
        }
        // 并发上传共享目录锁互不阻塞；恢复扫描持排他锁时等待其结束，而不是失败。
        DirectoryLock directoryClaim(path.parent_path(), DirectoryLock::Mode::SharedWait);
        fileLock_ = std::make_unique<StagedFileLock>(path, true);
        output_.open(path, std::ios::binary | std::ios::trunc);
        if (!output_) {
            throw std::runtime_error("Cannot create upload file");
        }
    }

    ~FirmwareUpload() {
        output_.close();
        std::error_code ignored;
        std::filesystem::remove(path, ignored);
    }

    FirmwareUpload(const FirmwareUpload&) = delete;
    FirmwareUpload& operator=(const FirmwareUpload&) = delete;

    void appendBytes(std::string_view bytes) {
        if (finished_ || bytes.empty() || bytes.size() > kChunkBytes || bytes.size() > size - received) {
            throw std::invalid_argument("Upload exceeds declared size");
        }
        output_.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
        if (!output_ || EVP_DigestUpdate(digest_.get(), bytes.data(), bytes.size()) != 1) {
            throw std::runtime_error("Cannot persist upload chunk");
        }
        received += bytes.size();
    }

    std::string finish() {
        if (received != size) {
            throw std::invalid_argument("Upload is incomplete");
        }
        if (finished_) {
            return hash_;
        }
        output_.flush();
        if (!output_) {
            throw std::runtime_error("Cannot flush upload file");
        }
        output_.close();
        std::array<unsigned char, 32> hash{};
        unsigned length{};
        if (EVP_DigestFinal_ex(digest_.get(), hash.data(), &length) != 1 || length != hash.size()) {
            throw std::runtime_error("Cannot finish upload digest");
        }
        finished_ = true;
        constexpr char digits[] = "0123456789abcdef";
        std::string result;
        result.reserve(64);
        for (auto value : hash) {
            result += digits[value >> 4];
            result += digits[value & 15];
        }
        hash_ = result;
        return hash_;
    }

    const std::string id;
    const std::filesystem::path path;
    const std::uint64_t size;
    std::uint64_t received{};

  private:
    std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> digest_;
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
        ruvia::db_query node;
        auto nodeBuilder = c.db().template repository<entities::EdgeNodeEntity>().query_builder();
        nodeBuilder.select({ { "capability", booleanText(node, db::jsonText(node, ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"capability">()), "dtu")) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()), Op::equal, ruvia::db_expr(ruvia::db_expr::value(nodeId)).cast(Type::uuid))).owned()));
        const auto nodes = co_await nodeBuilder.get_raw_many();
        if (nodes.empty()) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        std::string result = nodes.front()[0].template as<bool>().value_or(false) ? "{\"supported\":true,\"channels\":[" : "{\"supported\":false,\"channels\":[";
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<entities::EdgeDtuEntity>().query_builder();
        queryBuilder.select({ { "config", ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"config">()) }, { "status", ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"status">()) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"node_id">()), Op::equal, ruvia::db_expr(ruvia::db_expr::value(nodeId)).cast(Type::uuid))).owned())).order_by(ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"channel_id">()));
        const auto rows = co_await queryBuilder.get_raw_many();
        bool first = true;
        for (const auto& row : rows) {
            if (!first) {
                result += ',';
            }
            first = false;
            std::string config(row[0].value().value_or("{}"));
            config.pop_back();
            result += config + ",\"status\":" + std::string(row[1].value().value_or("{}")) + "}";
        }
        co_return result + "]}";
    }

    template <typename Context>
    ruvia::task<IoStateDto> ioState(Context& c, std::string_view nodeId) {
        auto database = c.db();
        co_return co_await loadIoState(c, database, nodeId);
    }

    template <typename Context>
    ruvia::task<TaskDto> controlIo(Context& c, std::string_view nodeId, const IoControlBody& body) {
        using Task = entities::EdgeTaskEntity;
        const auto id = body.template get<"idempotencyKey">().view();
        const auto channel = body.template get<"channel">().view();
        auto transaction = co_await c.db().begin_transaction();
        co_await transaction.advisory_lock(service::message::lock::kAcquisitionConfiguration);
        ruvia::db_find_options existing;
        existing.where_ = Task::column<"id">() == id;
        if (const auto previous = co_await transaction.template repository<Task>().find_one(existing)) {
            if (previous->template get<"node_id">() != nodeId || std::string_view(previous->template get<"created_by">()) != std::string_view(c.userId) || previous->template get<"task_type">() != service::message::edge::kIoTaskType) {
                service::common::fail(17003, "该操作标识已被其他请求使用", 409);
            }
            const auto request = std::move(ruvia::parse_json<service::message::edge::IoTaskRequest>(previous->template get<"request">())).take_value();
            if (request.template get<"channel">().view() != channel || request.template get<"value">().value_ != body.template get<"value">().value_) {
                service::common::fail(17003, "该操作标识已被其他请求使用", 409);
            }
            TaskDto answer{};
            answer.template set<"id">(id).template set<"taskType">(service::message::edge::kIoTaskType).template set<"status">(previous->template get<"status">());
            co_await transaction.commit();
            co_return answer;
        }
        std::string validatedSession;
        const auto state = co_await loadIoState(c, transaction, nodeId, &validatedSession);
        if (!state.template get<"online">().value_ || !state.template get<"current">().value_ || !state.template get<"controlSupported">().value_) {
            service::common::fail(17004, "节点离线、状态尚未就绪或固件不支持节点 IO 控制", 409);
        }
        const auto& channels = state.template get<"channels">();
        const auto target = std::ranges::find_if(channels, [&](const auto& row) {
            return row.template get<"state">().template get<"channel">().view() == channel;
        });
        if (target == channels.end() || target->template get<"state">().template get<"kind">().view() != "DO" || !target->template get<"state">().template get<"available">().value_ || !target->template get<"state">().template get<"controllable">().value_) {
            service::common::fail(17004, "该 IO 通道不可控制", 409);
        }
        if (!target->template get<"bindings">().empty() || target->template get<"pending">()) {
            service::common::fail(17003, "该 IO 通道已绑定设备或有未完成的控制操作", 409);
        }
        const auto lease = co_await c.redis().get(service::message::edge::sessionKey(nodeId));
        if (!lease || std::string_view(*lease) != std::string_view(validatedSession)) {
            service::common::fail(17019, "节点会话已变化，请刷新后重试", 409);
        }
        ruvia::db_query clock;
        clock.select({ ruvia::db_expr(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr(ruvia::db_expr::call("clock_timestamp")).extract(ruvia::db_date_part::epoch).expression(clock), Op::multiply, ruvia::db_expr::value(std::int64_t{ 1000 }))).cast(Type::big_int)).as("now") });
        const auto statement = clock.compile(ruvia::db_driver::postgresql);
        const auto times = co_await transaction.query(statement.sql(), statement.params());
        const auto startBefore = times.front()[0].template as<std::int64_t>().value() + 10000;
        service::message::edge::IoTaskRequest request{};
        request.template set<"channel">(channel).template set<"value">(body.template get<"value">().value_).template set<"session">(*lease).template set<"startBeforeMs">(startBefore);
        const auto json = ruvia::to_json(request);
        Task task;
        task.template set<"id">(id).template set<"node_id">(nodeId).template set<"task_type">(service::message::edge::kIoTaskType).template set<"created_by">(c.userId).template set<"request">(std::string_view(json.data(), json.size()));
        (void)co_await transaction.template repository<Task>().insert(task);
        co_await transaction.commit();
        module_pb::CommandRequest command;
        std::uint8_t bytes[16]{};
        (void)service::common::uuidBytes(id, bytes);
        command.set_command_id(binary(bytes, sizeof(bytes)));
        command.set_external_io(true);
        command.set_node_io_channel(std::string(channel));
        command.set_start_before_ms(startBefore);
        command.set_timeout_ms(3000);
        auto* value = command.add_values();
        value->set_element_id(std::string(channel));
        value->mutable_expected()->set_kind(module_pb::VALUE_STRING);
        value->mutable_expected()->set_string_value(body.template get<"value">().value_ ? "1" : "0");
        co_await queueControl(c, nodeId, service::message::edge::kQueueIoOperation, command);
        TaskDto answer{};
        answer.template set<"id">(id).template set<"taskType">(service::message::edge::kIoTaskType).template set<"status">("pending");
        co_return answer;
    }

    template <typename Context>
    ruvia::task<void> saveDtuChannel(Context& c, std::string_view nodeId, const DtuChannelBody& body, std::string_view json) {
        co_await requireNodeCapability(c, nodeId, "dtu", "DTU 透传");
        const auto stringValue = [](const auto& value, std::string_view fallback) {
            return value ? std::string(value->view()) : std::string(fallback);
        };
        module_pb::DtuConfig config;
        std::array<std::uint8_t, 16> id{};
        const auto channelId = body.get<"channelId">().view();
        if (!service::common::uuidBytes(channelId, id.data())) {
            service::common::fail(17003, "通道 ID 无效", 400);
        }
        config.set_channel_id(binary(id.data(), id.size()));
        config.set_name(body.get<"name">().view());
        config.set_enabled(body.get<"enabled">().value_);
        config.set_debug_enabled(body.get<"debugEnabled">() && body.get<"debugEnabled">()->value_);
        config.set_north_host(body.get<"northHost">().view());
        config.set_north_port(static_cast<std::uint32_t>(body.get<"northPort">().value_));
        config.set_max_clients(static_cast<std::uint32_t>(body.get<"maxClients">().value_));
        config.set_queue_bytes(static_cast<std::uint32_t>(body.get<"queueBytes">().value_));
        config.set_serial_frame_ms(static_cast<std::uint32_t>(body.get<"serialFrameMs">().value_));
        config.set_uplink_only(body.get<"uplinkOnly">() && body.get<"uplinkOnly">()->value_);
        const auto mode = body.get<"southMode">().view();
        if (mode == "serial") {
            const auto path = stringValue(body.get<"serialPath">(), "");
            const auto baud = body.get<"baudRate">() ? body.get<"baudRate">()->value_ : 9600;
            const auto bits = body.get<"dataBits">() ? body.get<"dataBits">()->value_ : 8;
            const auto stops = body.get<"stopBits">() ? body.get<"stopBits">()->value_ : 1;
            const auto parity = stringValue(body.get<"parity">(), "none");
            constexpr std::array<std::int64_t, 11> rates{ 300, 600, 1200, 2400, 4800, 9600, 19200, 38400, 57600, 115200, 230400 };
            if (!path.starts_with("/dev/") || std::ranges::find(rates, baud) == rates.end() || bits < 5 || bits > 8 || stops < 1 || stops > 2 ||
                (parity != "none" && parity != "even" && parity != "odd")) {
                service::common::fail(17003, "串口参数无效", 400);
            }
            config.set_south_mode(module_pb::LINK_MODE_SERIAL);
            auto* serial = config.mutable_serial();
            serial->set_channel(path);
            serial->set_baud_rate(static_cast<std::uint32_t>(baud));
            serial->set_data_bits(static_cast<std::uint32_t>(bits));
            serial->set_stop_bits(static_cast<std::uint32_t>(stops));
            serial->set_parity(parity);
            serial->set_rs485(body.get<"rs485">() && body.get<"rs485">()->value_);
        } else {
            const auto host = stringValue(body.get<"southHost">(), "");
            if (host.empty() || !body.get<"southPort">()) {
                service::common::fail(17003, "请输入南向地址和端口", 400);
            }
            config.set_south_mode(mode == "tcp_server" ? module_pb::LINK_MODE_TCP_SERVER : module_pb::LINK_MODE_TCP_CLIENT);
            config.set_south_host(host);
            config.set_south_port(static_cast<std::uint32_t>(body.get<"southPort">()->value_));
        }
        const auto decodePacket = [](std::string_view hex) {
            std::string packet;
            if (hex.size() > 512 || hex.size() % 2) {
                service::common::fail(17003, "报文 HEX 必须为完整字节且不超过 256 字节", 400);
            }
            for (std::size_t i = 0; i < hex.size(); i += 2) {
                const int high = service::common::hexDigit(hex[i]), low = service::common::hexDigit(hex[i + 1]);
                if (high < 0 || low < 0) {
                    service::common::fail(17003, "报文 HEX 无效", 400);
                }
                packet.push_back(static_cast<char>((high << 4) | low));
            }
            return packet;
        };
        config.set_registration(decodePacket(stringValue(body.get<"registrationHex">(), "")));
        config.set_heartbeat(decodePacket(stringValue(body.get<"heartbeatHex">(), "")));
        const auto heartbeatInterval = body.get<"heartbeatIntervalSec">() ? body.get<"heartbeatIntervalSec">()->value_ : 0;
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
            service::common::fail(17005, "透传配置编码失败", 500);
        }
        std::string encoded;
        constexpr char digits[] = "0123456789abcdef";
        for (unsigned char byte : wire) {
            encoded += digits[byte >> 4];
            encoded += digits[byte & 15];
        }
        auto transaction = co_await c.db().begin_transaction();
        ruvia::db_query lock;
        auto lockBuilder = transaction.template repository<entities::EdgeNodeEntity>().query_builder();
        lockBuilder.select({ { "id", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()), Op::equal, ruvia::db_expr(ruvia::db_expr::value(nodeId)).cast(Type::uuid))).owned())).set_lock({ .mode_ = ruvia::db_row_lock::update });
        (void)co_await lockBuilder.get_raw_many();
        ruvia::db_query existing;
        auto existingBuilder = transaction.template repository<entities::EdgeDtuEntity>().query_builder();
        existingBuilder.select({ { "channel_id", ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"channel_id">()) }, { "wire_hex", ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"wire_hex">()) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"node_id">()), Op::equal, ruvia::db_expr(ruvia::db_expr::value(nodeId)).cast(Type::uuid))).owned()));
        const auto rows = co_await existingBuilder.get_raw_many();
        bool found = false;
        for (const auto& row : rows) {
            if (row[0].value().value_or("") == channelId) {
                found = true;
                continue;
            }
            if (!config.enabled()) {
                continue;
            }
            const auto encodedOther = row[1].value().value_or("");
            std::string wireOther;
            for (std::size_t i = 0; i + 1 < encodedOther.size(); i += 2) {
                wireOther.push_back(static_cast<char>((service::common::hexDigit(encodedOther[i]) << 4) | service::common::hexDigit(encodedOther[i + 1])));
            }
            module_pb::DtuConfig other;
            if (!other.ParseFromString(wireOther)) {
                service::common::fail(17005, "已存透传配置无法解析", 500);
            }
            if (!other.enabled() || other.south_mode() != config.south_mode()) {
                continue;
            }
            if ((mode == "serial" && other.serial().channel() == config.serial().channel()) ||
                (mode == "tcp_server" && other.south_port() == config.south_port())) {
                service::common::fail(17003, "该南向串口或监听端口已被另一个透传通道占用", 409);
            }
        }
        if (!found && rows.size() >= 8) {
            service::common::fail(17003, "每个节点最多 8 个透传通道", 409);
        }
        ruvia::db_query save;
        const std::array<std::string_view, 4> saveColumns{ entities::EdgeDtuEntity::column_name<"node_id">(), entities::EdgeDtuEntity::column_name<"channel_id">(), entities::EdgeDtuEntity::column_name<"config">(), entities::EdgeDtuEntity::column_name<"wire_hex">() };
        auto saveBuilder = transaction.template repository<entities::EdgeDtuEntity>().insert_builder();
        ruvia::db_values_builder saveValues(saveColumns);
        saveValues.row({ ruvia::db_expr(ruvia::db_expr::value(nodeId)).cast(Type::uuid), ruvia::db_expr(ruvia::db_expr::value(channelId)).cast(Type::uuid), ruvia::db_expr(ruvia::db_expr::value(json)).cast(Type::jsonb), ruvia::db_expr::value(encoded) });
        ruvia::db_conflict_options conflict;

        const std::array<ruvia::borrowed_text, 2> conflictColumns1{ { entities::EdgeDtuEntity::column_name<"node_id">(), entities::EdgeDtuEntity::column_name<"channel_id">() } };
        conflict.conflict_target_ = conflictColumns1;

        const std::array<ruvia::db_assignment, 3> conflictUpdates2{ { { entities::EdgeDtuEntity::column_name<"config">(), ruvia::db_expr::excluded(entities::EdgeDtuEntity::column_name<"config">()) }, { entities::EdgeDtuEntity::column_name<"wire_hex">(), ruvia::db_expr::excluded(entities::EdgeDtuEntity::column_name<"wire_hex">()) }, { entities::EdgeDtuEntity::column_name<"status">(), ruvia::db_expr(ruvia::db_expr::value("{}")).cast(Type::jsonb) } } };
        conflict.update_set_ = conflictUpdates2;

        saveBuilder.insert_from(saveColumns, saveValues.query()).on_conflict(conflict);
        (void)co_await saveBuilder.execute();
        co_await transaction.commit();
        try {
            (void)co_await queueSnapshot(c, nodeId, c.userId);
        } catch (...) {
            service::common::fail(17005, "配置已保存，下发未成功，请点击同步配置重试", 502);
        }
    }

    template <typename Context>
    ruvia::task<void> deleteDtuChannel(Context& c, std::string_view nodeId, std::string_view channelId) {
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<entities::EdgeDtuEntity>().delete_builder();
        queryBuilder.where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"node_id">()), Op::equal, ruvia::db_expr(ruvia::db_expr::value(nodeId)).cast(Type::uuid))).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"channel_id">()), Op::equal, ruvia::db_expr(ruvia::db_expr::value(channelId)).cast(Type::uuid))).owned()));
        (void)co_await queryBuilder.execute();
        try {
            (void)co_await queueSnapshot(c, nodeId, c.userId);
        } catch (...) {
            service::common::fail(17005, "配置已删除，下发未成功，请点击同步配置重试", 502);
        }
    }

    template <typename Context>
    static ruvia::task<std::uint64_t> queueSnapshot(Context& context, std::string_view nodeId, std::string_view userId) {
        if (!service::common::isUuid(nodeId)) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        const auto revision = co_await service::utils::callRpc(
            context,
            "edge",
            "queue-snapshot",
            service::message::rpc::encodeLinePair(nodeId, userId)
        );
        const auto parsed = service::utils::parseInt64(
            std::optional<std::string_view>(revision)
        );
        if (!parsed || *parsed < 0) {
            service::common::fail(17005, "边缘配置生成失败", 502);
        }
        co_return static_cast<std::uint64_t>(*parsed);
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
            std::uint8_t bytes[16]{};
            if (!service::common::isUuid(entries[index].view()) ||
                !service::common::uuidBytes(entries[index].view(), bytes) ||
                !requested.emplace(service::common::uuidText(bytes), index).second) {
                service::common::fail(17003, "节点排序列表包含无效或重复的节点 ID", 400);
            }
        }
        auto transaction = co_await c.db().begin_transaction();
        co_await transaction.advisory_lock(service::message::lock::kEdgeNodeOrder);
        // Match the UUID lock order used by device connection changes. The
        // locked CTE is then read in card order without changing lock order.
        ruvia::db_query locked;
        locked.select({ ruvia::db_expr(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">())), ruvia::db_expr(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"sort_order">())), ruvia::db_expr(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"created_at">())) })
            .from(entities::EdgeNodeEntity::table_name())
            .order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()))
            .lock({ .mode_ = ruvia::db_row_lock::update });
        ruvia::db_query query;
        auto nodes = transaction.template repository<entities::EdgeNodeEntity>().query_builder();
        nodes.with("locked_nodes", locked).from_cte("locked_nodes").select({ { "id", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) }, { "sort_order", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"sort_order">()) } }).order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"sort_order">())).add_order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"created_at">()), ruvia::order_direction::desc).add_order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()));
        const auto rows = co_await nodes.get_raw_many();
        std::vector<std::size_t> requestedRows(entries.size());
        std::size_t selected = 0;
        for (std::size_t index = 0; index < rows.size(); ++index) {
            if (const auto found = requested.find(rows[index][0].value().value_or("")); found != requested.end()) {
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
            if (requested.contains(rows[index][0].value().value_or(""))) {
                changed = changed || requestedRows[selected] != index;
                ++selected;
            }
        }
        if (!changed) {
            co_await transaction.commit();
            co_return;
        }
        selected = 0;
        for (std::size_t index = 0; index < rows.size(); ++index) {
            const auto source = requested.contains(rows[index][0].value().value_or(""))
                ? requestedRows[selected++]
                : index;
            if (rows[source][1].template as<std::int64_t>().value_or(0) == static_cast<std::int64_t>(index)) {
                continue;
            }
            ruvia::db_query update;
            auto ordered = transaction.template repository<entities::EdgeNodeEntity>().update_builder();
            ordered.set({ entities::EdgeNodeEntity::column_name<"sort_order">(), ruvia::db_expr::value(static_cast<std::int32_t>(index)) })
                .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()), Op::equal, ruvia::db_expr(ruvia::db_expr::value(rows[source][0].value().value_or(""))).cast(Type::uuid))).owned()));
            (void)co_await ordered.execute();
        }
        co_await transaction.commit();
    }

    template <typename Context>
    ruvia::task<ruvia::boxed_array<EdgeNodeDto>> inventory(Context& c) {
        ruvia::db_query queryExpressions;
        auto query = nodeSelect(c.db());
        query.order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"sort_order">(), "node"))
            .add_order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"created_at">(), "node"), ruvia::order_direction::desc)
            .add_order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">(), "node"));
        co_return co_await nodeRows(c, query);
    }

    // Inventory rows of `ids` that still exist (same row shape as inventory()).
    template <typename Context>
    ruvia::task<ruvia::boxed_array<EdgeNodeDto>> inventory(Context& c, const service::message::live::ChangeSet::Ids& ids) {
        ruvia::db_query queryExpressions;
        auto query = nodeSelect(c.db());
        const auto values = uuidList(queryExpressions, ids);
        if (values.empty()) {
            co_return ruvia::boxed_array<EdgeNodeDto>{};
        }
        query.where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">(), "node"), Op::in, ruvia::db_expr::list(values))).owned()));
        query.order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"sort_order">(), "node"))
            .add_order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"created_at">(), "node"), ruvia::order_direction::desc)
            .add_order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">(), "node"));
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
            ruvia::db_query query;
            const auto groups = uuidList(query, **ids);
            if (!groups.empty()) {
                auto queryBuilder = c.db().template repository<entities::EdgeNodeEntity>().query_builder();
                queryBuilder.select({ { "id", ruvia::db_expr(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">())).cast(Type::text) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"group_id">()), Op::in, ruvia::db_expr::list(groups))).owned()));
                for (const auto& row : co_await queryBuilder.get_raw_many()) {
                    result.emplace(row[0].value().value_or(std::string_view{}));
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
        ruvia::db_query query;
        const auto values = uuidList(query, networks);
        if (values.empty()) {
            co_return result;
        }
        const auto node = ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">());
        auto queryBuilder = c.db().template repository<service::vpn::entities::VpnPeerEntity>().query_builder();
        queryBuilder.select({ { "value0", ruvia::db_expr(node).cast(Type::text) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">()), Op::in, ruvia::db_expr::list(values))).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(Unary::is_not_null, node)).owned()));
        for (const auto& row : co_await queryBuilder.get_raw_many()) {
            result.emplace(row[0].value().value_or(std::string_view{}));
        }
        co_return result;
    }

    // VPN networks in which `nodeId` holds a peer.
    template <typename Context>
    ruvia::task<service::message::live::ChangeSet::Ids> nodeNetworks(Context& c, std::string_view nodeId) {
        service::message::live::ChangeSet::Ids result;
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::vpn::entities::VpnPeerEntity>().query_builder();
        queryBuilder.select({ { "network_id", ruvia::db_expr(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">())).cast(Type::text) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">()), Op::equal, ruvia::db_expr(ruvia::db_expr::value(nodeId)).cast(Type::uuid))).owned()));
        for (const auto& row : co_await queryBuilder.get_raw_many()) {
            result.emplace(row[0].value().value_or(std::string_view{}));
        }
        co_return result;
    }

    template <typename Context>
    ruvia::task<std::string> vpnState(Context& c, std::string_view nodeId) {
        co_await service::middleware::authPort(c).requirePermission(c, c.userId, "iot:vpn:query");
        const auto peers = co_await service::vpn::VpnService::instance().peers(c, std::nullopt, std::string(nodeId));
        const auto routes = co_await service::vpn::VpnService::instance().routes(c, std::nullopt, std::string(nodeId));
        co_return "{\"peers\":" + peers + ",\"routes\":" + routes + "}";
    }

    template <typename Context>
    ruvia::task<EdgePageDto> list(Context& c, std::int64_t page, std::int64_t pageSize, std::optional<std::string> keyword, std::optional<std::string> status, std::optional<std::string> groupId) {
        page = std::max<std::int64_t>(1, page);
        pageSize = std::clamp<std::int64_t>(pageSize, 1, 100);
        if (page - 1 > std::numeric_limits<std::int64_t>::max() / pageSize) {
            service::common::fail(17003, "分页范围无效", 400);
        }
        ruvia::db_query count;
        auto countBuilder = c.db().template repository<entities::EdgeNodeEntity>().query_builder("node");
        countBuilder.select({ { "value0", ruvia::db_expr::aggregate("count", { ruvia::db_expr::star() }) } }).template join<entities::EdgeNodeGroupEntity>(ruvia::db_join_type::left, "group_item", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"group_id">(), "node"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">(), "group_item"))).owned()));
        applyNodeFilters(countBuilder, count, keyword, status, groupId);
        const auto countRows = co_await countBuilder.get_raw_many();
        const auto total = countRows.empty()
            ? std::int64_t{ 0 }
            : countRows.front()[0].template as<std::int64_t>().value_or(0);

        ruvia::db_query queryExpressions;
        auto query = nodeSelect(c.db());
        applyNodeFilters(query, queryExpressions, keyword, status, groupId);
        query.order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"sort_order">(), "node"))
            .add_order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"created_at">(), "node"), ruvia::order_direction::desc)
            .add_order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">(), "node"))
            .limit(static_cast<std::uint64_t>(pageSize))
            .offset(static_cast<std::uint64_t>((page - 1) * pageSize));
        const auto rows = co_await query.get_raw_many();
        ruvia::boxed_array<EdgeNodeDto> nodes{};
        for (const auto& row : rows) {
            auto& node = nodes.emplace_back();
            co_await fillNode(c, node, row);
        }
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
        const auto groupId = ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">(), "group_item");
        const auto parentId = ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"parent_id">(), "group_item");
        const auto name = ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"name">(), "group_item");
        const auto status = ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"status">(), "group_item");
        const auto sortOrder = ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"sort_order">(), "group_item");
        const auto remark = ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"remark">(), "group_item");
        auto queryBuilder = c.db().template repository<entities::EdgeNodeGroupEntity>().query_builder("group_item");
        queryBuilder.select({ { "value0", ruvia::db_expr(groupId).cast(ruvia::db_data_type::text) }, { "value1", name }, { "value2", ruvia::db_expr::coalesce({ ruvia::db_expr(parentId).cast(ruvia::db_data_type::text), ruvia::db_expr(ruvia::db_expr::value("")).cast(ruvia::db_data_type::text) }) }, { "value3", status }, { "value4", sortOrder }, { "value5", ruvia::db_expr::coalesce({ remark, ruvia::db_expr(ruvia::db_expr::value("")).cast(ruvia::db_data_type::text) }) }, { "id", ruvia::db_expr::aggregate("count", { ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">(), "node") }) } }).template join<entities::EdgeNodeEntity>(ruvia::db_join_type::left, "node", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"group_id">(), "node"), ruvia::db_binary_operator::equal, groupId)).owned())).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">(), "group_item"))).owned())).group_by({ groupId, name, parentId, status, sortOrder, remark }).order_by(sortOrder).add_order_by(groupId);
        const auto rows = co_await queryBuilder.get_raw_many();
        ruvia::boxed_array<EdgeGroupDto> result{};
        for (const auto& row : rows) {
            auto& item = result.emplace_back();
            item.template set<"id">(row[0].value().value_or(std::string_view{}));
            item.template set<"name">(row[1].value().value_or(std::string_view{}));
            item.template set<"parentId">(row[2].value().value_or(std::string_view{}));
            item.template set<"status">(row[3].value().value_or(std::string_view{}));
            item.template set<"sortOrder">(integer(row[4].value().value_or(std::string_view{})));
            item.template set<"remark">(row[5].value().value_or(std::string_view{}));
            item.template set<"nodeCount">(integer(row[6].value().value_or(std::string_view{})));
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
        auto duplicateBuilder = c.db().template repository<entities::EdgeNodeGroupEntity>().query_builder();
        duplicateBuilder.select({ { "value0", ruvia::db_expr(ruvia::db_expr::value(1)).cast(ruvia::db_data_type::integer) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"name">()), ruvia::db_binary_operator::equal, ruvia::db_expr::value(name))).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()))).owned())).limit(1);
        const auto duplicateRows = co_await duplicateBuilder.get_raw_many();
        if (!duplicateRows.empty()) {
            service::common::fail(17002, "边缘节点分组名称已存在", 409);
        }
        const auto status = body.get<"status">()
            ? std::string(body.get<"status">()->view())
            : std::string{ "enabled" };
        const auto sortOrder = body.get<"sortOrder">()
            ? static_cast<std::int64_t>(*body.get<"sortOrder">())
            : 0;
        const auto remark = body.get<"remark">()
            ? std::string(body.get<"remark">()->view())
            : std::string{};
        const auto groupId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        ruvia::db_query query;
        const std::array<std::string_view, 7> queryColumns{ entities::EdgeNodeGroupEntity::column_name<"id">(), entities::EdgeNodeGroupEntity::column_name<"name">(), entities::EdgeNodeGroupEntity::column_name<"parent_id">(), entities::EdgeNodeGroupEntity::column_name<"status">(), entities::EdgeNodeGroupEntity::column_name<"sort_order">(), entities::EdgeNodeGroupEntity::column_name<"remark">(), entities::EdgeNodeGroupEntity::column_name<"created_by">() };
        auto queryBuilder = c.db().template repository<entities::EdgeNodeGroupEntity>().insert_builder();
        ruvia::db_values_builder queryValues(queryColumns);
        queryValues.row({ ruvia::db_expr(ruvia::db_expr::value(groupId)).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(name), db::nullableUuid(query, parentId), ruvia::db_expr(ruvia::db_expr::value(status)).cast({ .custom_name_ = "status_enum" }), ruvia::db_expr(ruvia::db_expr::value(sortOrder)).cast(ruvia::db_data_type::integer), nullableText(query, remark), ruvia::db_expr(ruvia::db_expr::value(c.userId)).cast(ruvia::db_data_type::uuid) });
        queryBuilder.insert_from(queryColumns, queryValues.query());
        (void)co_await queryBuilder.execute();
    }

    template <typename Context>
    ruvia::task<void> updateGroup(Context& c, std::string_view id, const EdgeGroupBody& body) {
        ruvia::db_query current;
        auto currentBuilder = c.db().template repository<entities::EdgeNodeGroupEntity>().query_builder();
        currentBuilder.select({ { "value0", ruvia::db_expr(ruvia::db_expr::value(1)).cast(ruvia::db_data_type::integer) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()), ruvia::db_binary_operator::equal, ruvia::db_expr(ruvia::db_expr::value(id)).cast(ruvia::db_data_type::uuid))).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()))).owned())).limit(1);
        const auto currentRows = co_await currentBuilder.get_raw_many();
        if (currentRows.empty()) {
            service::common::fail(17001, "边缘节点分组不存在", 404);
        }
        const auto name = std::string(body.get<"name">().view());
        const auto parentId = body.get<"parentId">()
            ? std::string(body.get<"parentId">()->view())
            : std::string{};
        co_await validateGroupParent(c, parentId, id);
        ruvia::db_query duplicate;
        auto duplicateBuilder = c.db().template repository<entities::EdgeNodeGroupEntity>().query_builder();
        duplicateBuilder.select({ { "value0", ruvia::db_expr(ruvia::db_expr::value(1)).cast(ruvia::db_data_type::integer) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"name">()), ruvia::db_binary_operator::equal, ruvia::db_expr::value(name))).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()), ruvia::db_binary_operator::not_equal, ruvia::db_expr(ruvia::db_expr::value(id)).cast(ruvia::db_data_type::uuid))).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()))).owned())).limit(1);
        const auto duplicateRows = co_await duplicateBuilder.get_raw_many();
        if (!duplicateRows.empty()) {
            service::common::fail(17002, "边缘节点分组名称已存在", 409);
        }
        const auto status = body.get<"status">()
            ? std::string(body.get<"status">()->view())
            : std::string{ "enabled" };
        const auto sortOrder = body.get<"sortOrder">()
            ? static_cast<std::int64_t>(*body.get<"sortOrder">())
            : 0;
        const auto remark = body.get<"remark">()
            ? std::string(body.get<"remark">()->view())
            : std::string{};
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<entities::EdgeNodeGroupEntity>().update_builder();
        queryBuilder.set({ entities::EdgeNodeGroupEntity::column_name<"name">(), ruvia::db_expr::value(name) }).set({ entities::EdgeNodeGroupEntity::column_name<"parent_id">(), db::nullableUuid(query, parentId) }).set({ entities::EdgeNodeGroupEntity::column_name<"status">(), ruvia::db_expr(ruvia::db_expr::value(status)).cast({ .custom_name_ = "status_enum" }) }).set({ entities::EdgeNodeGroupEntity::column_name<"sort_order">(), ruvia::db_expr(ruvia::db_expr::value(sortOrder)).cast(ruvia::db_data_type::integer) }).set({ entities::EdgeNodeGroupEntity::column_name<"remark">(), nullableText(query, remark) }).set({ entities::EdgeNodeGroupEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()), ruvia::db_binary_operator::equal, ruvia::db_expr(ruvia::db_expr::value(id)).cast(ruvia::db_data_type::uuid))).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()))).owned()));
        (void)co_await queryBuilder.execute();
    }

    template <typename Context>
    ruvia::task<void> removeGroup(Context& c, std::string_view id) {
        ruvia::db_query current;
        auto currentBuilder = c.db().template repository<entities::EdgeNodeGroupEntity>().query_builder();
        currentBuilder.select({ { "value0", ruvia::db_expr(ruvia::db_expr::value(1)).cast(ruvia::db_data_type::integer) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()), ruvia::db_binary_operator::equal, ruvia::db_expr(ruvia::db_expr::value(id)).cast(ruvia::db_data_type::uuid))).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()))).owned())).limit(1);
        const auto currentRows = co_await currentBuilder.get_raw_many();
        if (currentRows.empty()) {
            service::common::fail(17001, "边缘节点分组不存在", 404);
        }

        ruvia::db_query removal;
        const auto targetId = ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">(), "target");
        ruvia::db_query child;
        child.select(ruvia::db_expr(ruvia::db_expr(ruvia::db_expr::value(1)).cast(ruvia::db_data_type::integer)))
            .from(entities::EdgeNodeGroupEntity::table_name(), "child")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"parent_id">(), "child"), ruvia::db_binary_operator::equal, targetId)).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">(), "child"))).owned()))
            .limit(1);
        ruvia::db_query node;
        node.select(ruvia::db_expr(ruvia::db_expr(ruvia::db_expr::value(1)).cast(ruvia::db_data_type::integer)))
            .from(entities::EdgeNodeEntity::table_name(), "node")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"group_id">(), "node"), ruvia::db_binary_operator::equal, targetId)).owned()))
            .limit(1);
        auto removalBuilder = c.db().template repository<entities::EdgeNodeGroupEntity>().update_builder("target");
        removalBuilder.set({ entities::EdgeNodeGroupEntity::column_name<"deleted_at">(), ruvia::db_expr::call("now") }).set({ entities::EdgeNodeGroupEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(targetId, ruvia::db_binary_operator::equal, ruvia::db_expr(ruvia::db_expr::value(id)).cast(ruvia::db_data_type::uuid))).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">(), "target"))).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::not_, ruvia::db_predicate::exists(child))).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::not_, ruvia::db_predicate::exists(node))).owned()));
        const auto removed = co_await removalBuilder.execute();
        if (removed.affected_rows() == 0) {
            service::common::fail(17004, "请先移除子分组和边缘节点", 409);
        }
    }

    template <typename Context>
    ruvia::task<EdgeNodeDto> detail(Context& c, std::string_view id) {
        ruvia::db_query queryExpressions;
        auto query = nodeSelect(c.db());
        query.where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">(), "node"), ruvia::db_binary_operator::equal, ruvia::db_expr(ruvia::db_expr::value(id)).cast(ruvia::db_data_type::uuid))).owned()))
            .limit(1);
        const auto rows = co_await query.get_raw_many();
        if (rows.empty()) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        EdgeNodeDto node{};
        co_await fillNode(c, node, rows.front());
        node.template set<"interfaces">(co_await interfaces(c, id));
        node.template set<"networks">(co_await networks(c, id));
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
            ruvia::db_query update;
            auto updateBuilder = c.db().template repository<entities::EdgeNodeEntity>().update_builder();
            updateBuilder.set({ entities::EdgeNodeEntity::column_name<"enrollment_status">(), ruvia::db_expr::value(status) }).set({ entities::EdgeNodeEntity::column_name<"name">(), nullableText(update, name) }).set({ entities::EdgeNodeEntity::column_name<"approved_by">(), ruvia::db_expr(ruvia::db_expr::value(c.userId)).cast(ruvia::db_data_type::uuid) }).set({ entities::EdgeNodeEntity::column_name<"approved_at">(), ruvia::db_expr::call("now") }).set({ entities::EdgeNodeEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()), ruvia::db_binary_operator::equal, ruvia::db_expr(ruvia::db_expr::value(id)).cast(ruvia::db_data_type::uuid))).owned())).returning({ { "imei", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"imei">()) } });
            const auto updated = co_await updateBuilder.get_raw_many();
            if (updated.empty()) {
                service::common::fail(17001, "边缘节点不存在", 404);
            }
            const auto key = service::message::edge::authKey(
                updated.front()[0].value().value_or(std::string_view{})
            );
            const auto value = std::string(id) + "|" + status;
            stage = "redis";
            co_await c.redis().set(key, value);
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
                    std::cerr << "edge enrollment initial config sync skipped: node_id=" << id
                              << " error=" << error.what() << '\n';
                } catch (...) {
                    std::cerr << "edge enrollment initial config sync skipped: node_id=" << id
                              << " error=unknown exception\n";
                }
            }
        } catch (const std::exception& error) {
            std::cerr << "edge enrollment update failed: stage=" << stage << " node_id=" << id
                      << " status=" << status << " error=" << error.what() << '\n';
            throw;
        }
    }

    // 只删除仍处于待处理状态的注册申请；状态谓词与删除在同一语句内，防止并发批准后误删。
    template <typename Database>
    static auto pendingEnrollmentRemoval(Database&& database, std::string_view id) {
        ruvia::db_query removal;
        auto removalBuilder = database.template repository<entities::EdgeNodeEntity>().delete_builder();
        removalBuilder.where(ruvia::db_predicate(ruvia::db_expr((entities::EdgeNodeEntity::column<"id">() == id && entities::EdgeNodeEntity::column<"enrollment_status">() == "pending").expression(removal)).owned())).returning({ { "id", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) } });
        return removalBuilder;
    }

    template <typename Context>
    ruvia::task<void> removeEnrollment(Context& c, std::string_view id) {
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<entities::EdgeNodeEntity>().query_builder();
        queryBuilder.select({ { "imei", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"imei">()) }, { "enrollment_status", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"enrollment_status">()) } }).where(ruvia::db_predicate(ruvia::db_expr((entities::EdgeNodeEntity::column<"id">() == id).expression(query)).owned())).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        const auto imei = std::string(rows.front()[0].value().value_or(std::string_view{}));
        if (rows.front()[1].value().value_or(std::string_view{}) != "pending") {
            service::common::fail(17021, "只能删除待处理的注册申请", 409);
        }

        auto transaction = co_await c.db().begin_transaction();
        const auto removal = pendingEnrollmentRemoval(transaction, id);
        std::optional<ruvia::db_rows> removed;
        try {
            removed.emplace(co_await removal.get_raw_many());
        } catch (const ruvia::db_error& error) {
            // 采集链路以 ON DELETE RESTRICT 外键引用节点（fk_link_edge_node）；节点不查询链路表，
            // 由数据库约束拒绝删除仍被引用的注册申请。
            if (error.sql_state() != std::optional<std::string_view>{ kForeignKeyViolation }) {
                throw;
            }
        }
        if (!removed) {
            service::common::fail(17021, "注册申请仍被采集链路引用，无法删除", 409);
        }
        if (removed->empty()) {
            service::common::fail(17021, "注册状态已变化，请刷新后重试", 409);
        }
        const std::array<std::string, 6> keys{
            service::message::edge::sessionKey(id),
            service::message::edge::metadataKey(id),
            service::message::edge::egressKey(id),
            service::message::edge::configKey(id),
            service::message::edge::configRevisionKey(id),
            service::message::edge::ioStateKey(id),
        };
        co_await c.redis().set(service::message::edge::authKey(imei), std::string(id) + "|pending");
        for (const auto& key : keys) {
            (void)co_await c.redis().del(key);
        }
        co_await transaction.commit();
        (void)co_await c.redis().del(service::message::edge::authKey(imei));
        // 删除节点会级联删除 edge_task，固件可能失去引用；通知固件回收重算最近截止时间。
        co_await scheduleFirmwareCleanup(c, "remove-enrollment");
    }

    template <typename Context>
    ruvia::task<void> renameNode(Context& c, std::string_view id, const NodeNameBody& body) {
        const auto& nameValue = body.get<"name">();
        if (nameValue.view().empty()) {
            service::common::fail(17003, "节点名称不能为空", 400);
        }
        const std::string name(nameValue.view());
        auto transaction = co_await c.db().begin_transaction();
        ruvia::db_query current;
        auto currentBuilder = transaction.template repository<entities::EdgeNodeEntity>().query_builder();
        currentBuilder.select({ { "name", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"name">()) } }).where(ruvia::db_predicate(ruvia::db_expr((entities::EdgeNodeEntity::column<"id">() == id).expression(current)).owned())).set_lock(ruvia::db_lock_options{});
        const auto nodes = co_await currentBuilder.get_raw_many();
        if (nodes.empty()) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        if (nodes.front()[0].value().value_or("") == name) {
            co_await transaction.commit();
            co_return;
        }
        ruvia::db_query update;
        auto updateBuilder = transaction.template repository<entities::EdgeNodeEntity>().update_builder();
        updateBuilder.set({ entities::EdgeNodeEntity::column_name<"name">(), ruvia::db_expr::value(name) }).set({ entities::EdgeNodeEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).where(ruvia::db_predicate(ruvia::db_expr((entities::EdgeNodeEntity::column<"id">() == id).expression(update)).owned())).returning({ { "id", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) } });
        const auto updated = co_await updateBuilder.get_raw_many();
        if (updated.empty()) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        // 链路列表展示边缘连接所属节点名称；节点模块不读取链路表，名称实际变化时通知链路查询。
        co_await service::system::OutboxService::enqueueQueryChange(transaction, "link", "", service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        co_await transaction.commit();
    }

    template <typename Context>
    ruvia::task<void> setNodeGroup(Context& c, std::string_view id, const NodeGroupBody& body) {
        const auto& maybeGroup = body.get<"groupId">();
        if (!maybeGroup) {
            service::common::fail(17003, "节点分组参数不能为空", 400);
        }
        const std::string groupId(maybeGroup->view());
        if (!groupId.empty()) {
            ruvia::db_query group;
            auto groupBuilder = c.db().template repository<entities::EdgeNodeGroupEntity>().query_builder();
            groupBuilder.select({ { "value0", ruvia::db_expr(ruvia::db_expr::value(1)).cast(ruvia::db_data_type::integer) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()), ruvia::db_binary_operator::equal, ruvia::db_expr(ruvia::db_expr::value(groupId)).cast(ruvia::db_data_type::uuid))).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"status">()), ruvia::db_binary_operator::equal, ruvia::db_expr(ruvia::db_expr::value("enabled")).cast({ .custom_name_ = "status_enum" }))).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()))).owned())).limit(1);
            const auto groupRows = co_await groupBuilder.get_raw_many();
            if (groupRows.empty()) {
                service::common::fail(17001, "边缘节点分组不存在或已停用", 404);
            }
        }
        ruvia::db_query update;
        auto updateBuilder = c.db().template repository<entities::EdgeNodeEntity>().update_builder();
        updateBuilder.set({ entities::EdgeNodeEntity::column_name<"group_id">(), db::nullableUuid(update, groupId) }).set({ entities::EdgeNodeEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()), ruvia::db_binary_operator::equal, ruvia::db_expr(ruvia::db_expr::value(id)).cast(ruvia::db_data_type::uuid))).owned())).returning({ { "id", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) } });
        const auto updated = co_await updateBuilder.get_raw_many();
        if (updated.empty()) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
    }

    template <typename Context>
    ruvia::task<void> queueNetwork(Context& c, std::string_view nodeId, const NetworkBody& body) {
        (void)co_await requireNetworkManagement(c, nodeId);
        const auto& configs = body.get<"interfaces">();
        if (configs.empty()) {
            service::common::fail(17003, "至少配置一个网络接口", 400);
        }
        const auto available = co_await manageableInterfaces(c, nodeId);
        std::unordered_set<std::string> names;
        std::unordered_set<std::string> previousNames;
        std::unordered_set<std::string> devices;
        const auto taskId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        module_pb::NetworkConfigRequest request;
        std::uint8_t requestId[16]{};
        if (!service::common::uuidBytes(taskId, requestId)) {
            service::common::fail(17005, "边缘命令编码失败", 500);
        }
        request.set_request_id(binary(requestId, 16));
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
                const std::string device = config.get<"device">()
                    ? std::string(config.get<"device">()->view())
                    : std::string{};
                const std::string ip =
                    config.get<"ip">() ? std::string(config.get<"ip">()->view()) : std::string{};
                const std::string gateway =
                    config.get<"gateway">() ? std::string(config.get<"gateway">()->view()) : std::string{};
                const bool bridge = config.get<"bridge">() && *config.get<"bridge">();
                const auto prefix =
                    config.get<"prefixLength">() ? static_cast<std::uint32_t>(*config.get<"prefixLength">()) : 0U;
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
            }
        }
        const auto rollbackTimeoutSec = body.get<"rollbackTimeoutSec">().value_or(60);
        if (rollbackTimeoutSec < 30 || rollbackTimeoutSec > 300) {
            service::common::fail(17003, "回滚等待时间必须在 30 - 300 秒之间", 400);
        }
        request.set_rollback_timeout_sec(static_cast<std::uint32_t>(rollbackTimeoutSec));
        co_await createNetworkTaskAndQueue(c, nodeId, taskId, configs.size(), request);
    }

    template <typename Context>
    ruvia::task<void> validateFirmwareTarget(Context& c, std::string_view nodeId) {
        co_await requireNodeCapability(c, nodeId, "firmwareUpdate", "远程刷写");
    }

    template <typename Context, typename Transaction>
    ruvia::task<module_pb::FirmwareUpdateRequest> createFirmwareTask(Context& c, Transaction& transaction, std::string_view nodeId, std::string_view firmwareId, bool keepSettings) {
        const std::string firmwareIdText(firmwareId);
        ruvia::db_query query;
        auto queryBuilder = transaction.template repository<entities::EdgeFirmwareEntity>().query_builder("firmware");
        queryBuilder.select({ { "sha256", ruvia::db_expr::column(entities::EdgeFirmwareEntity::column_name<"sha256">(), "firmware") }, { "size_bytes", ruvia::db_expr::column(entities::EdgeFirmwareEntity::column_name<"size_bytes">(), "firmware") } }).template join<entities::EdgeNodeEntity>(ruvia::db_join_type::inner, "node", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">(), "node"), ruvia::db_binary_operator::equal, ruvia::db_expr(ruvia::db_expr::value(nodeId)).cast(ruvia::db_data_type::uuid))).owned())).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeFirmwareEntity::column_name<"id">(), "firmware"), ruvia::db_binary_operator::equal, ruvia::db_expr(ruvia::db_expr::value(firmwareIdText)).cast(ruvia::db_data_type::uuid))).owned())).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(17009, "固件不存在", 404);
        }
        const auto& row = rows.front();
        const auto taskId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        module_pb::FirmwareUpdateRequest request;
        std::uint8_t bytes[32]{};
        if (!service::common::uuidBytes(taskId, bytes)) {
            service::common::fail(17010, "固件请求 ID 无效", 500);
        }
        const auto requestId = binary(bytes, 16);
        if (!hex(row[0].value().value_or(std::string_view{}), bytes, 32)) {
            service::common::fail(17010, "固件摘要无效", 500);
        }
        const auto size = static_cast<std::uint64_t>(
            integer(row[1].value().value_or(std::string_view{}))
        );
        if (size == 0) {
            service::common::fail(17010, "固件请求元数据无效", 500);
        }
        request.set_request_id(requestId);
        request.set_download_url("");
        request.set_sha256(binary(bytes, 32));
        request.set_size_bytes(size);
        request.set_keep_settings(keepSettings);
        const std::string json = "{\"firmware_id\":\"" + firmwareIdText + "\"}";
        ruvia::db_query task;
        const std::array<std::string_view, 5> taskColumns{ entities::EdgeTaskEntity::column_name<"id">(), entities::EdgeTaskEntity::column_name<"node_id">(), entities::EdgeTaskEntity::column_name<"task_type">(), entities::EdgeTaskEntity::column_name<"request">(), entities::EdgeTaskEntity::column_name<"created_by">() };
        auto taskBuilder = transaction.template repository<entities::EdgeTaskEntity>().insert_builder();
        ruvia::db_values_builder taskValues(taskColumns);
        taskValues.row({ ruvia::db_expr(ruvia::db_expr::value(taskId)).cast(Type::uuid), ruvia::db_expr(ruvia::db_expr::value(nodeId)).cast(Type::uuid), ruvia::db_expr::value("firmware"), ruvia::db_expr(ruvia::db_expr::value(json)).cast(Type::jsonb), ruvia::db_expr(ruvia::db_expr::value(c.userId)).cast(Type::uuid) });
        taskBuilder.insert_from(taskColumns, taskValues.query());
        (void)co_await taskBuilder.execute();
        co_return request;
    }

    template <typename Transaction>
    static ruvia::task<void> lockFirmwareStorage(Transaction& transaction) {
        // 与后台回收使用同一事务锁；同一 Worker 只使用此事务的连接。
        co_await transaction.advisory_lock(
            service::message::lock::kFirmwareStorageClass,
            service::message::lock::kFirmwareStorageObject
        );
    }

    template <typename Transaction>
    static ruvia::task<std::string> findReusableFirmware(Transaction& transaction, std::string_view hash, std::int64_t bytes) {
        ruvia::db_query query;
        auto queryBuilder = transaction.template repository<entities::EdgeFirmwareEntity>().query_builder();
        queryBuilder.select({ { "id", ruvia::db_expr(ruvia::db_expr::column(entities::EdgeFirmwareEntity::column_name<"id">())).cast(Type::text) }, { "storage_path", ruvia::db_expr::column(entities::EdgeFirmwareEntity::column_name<"storage_path">()) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeFirmwareEntity::column_name<"sha256">()), Op::equal, ruvia::db_expr::value(hash))).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeFirmwareEntity::column_name<"size_bytes">()), Op::equal, ruvia::db_expr::value(bytes))).owned())).order_by(ruvia::db_expr::column(entities::EdgeFirmwareEntity::column_name<"created_at">()), ruvia::order_direction::desc);
        const auto rows = co_await queryBuilder.get_raw_many();
        for (const auto& row : rows) {
            const std::filesystem::path path(std::string(row[1].value().value_or(std::string_view{})));
            std::error_code error;
            if (std::filesystem::is_regular_file(std::filesystem::symlink_status(path, error)) && !error &&
                std::filesystem::file_size(path, error) == static_cast<std::uint64_t>(bytes) && !error) {
                co_return std::string(row[0].value().value_or(std::string_view{}));
            }
        }
        co_return std::string{};
    }

    template <typename Context>
    ruvia::task<bool> reuseFirmware(Context& c, std::string_view nodeId, const FirmwareReuseBody& body) {
        co_await validateFirmwareTarget(c, nodeId);
        const auto hash = body.get<"sha256">().view();
        std::uint8_t digest[32]{};
        if (hash.size() != 64 || !hex(hash, digest, 32) ||
            hash.find_first_not_of("0123456789abcdef") != std::string_view::npos) {
            service::common::fail(17017, "固件摘要无效", 400);
        }
        auto transaction = co_await c.db().begin_transaction();
        co_await lockFirmwareStorage(transaction);
        const auto id = co_await findReusableFirmware(transaction, hash, body.get<"sizeBytes">().value_);
        if (id.empty()) {
            co_return false;
        }
        auto request = co_await createFirmwareTask(c, transaction, nodeId, id, body.get<"keepSettings">()->value_);
        co_await transaction.commit();
        co_await queueControl(c, nodeId, "queue-firmware", request);
        co_return true;
    }

    template <typename Context>
    ruvia::task<std::filesystem::path> prepareFirmwareUpload(Context& c, std::string_view nodeId) {
        co_await validateFirmwareTarget(c, nodeId);
        std::error_code error;
        auto directory = std::filesystem::absolute(c.template worker_state<FirmwareStorageConfig>().directory, error);
        if (error || (!std::filesystem::create_directories(directory, error) && error)) {
            service::common::fail(17011, "无法创建固件目录", 500);
        }
        co_return directory.lexically_normal();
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
            const auto claimed = co_await context.redis().set(key, "1", claim);
            if (!claimed.applied()) {
                co_return 0;
            }
            std::optional<std::size_t> removed;
            std::exception_ptr failure;
            try {
                removed = FirmwareUpload::recoverAbandoned(directory);
            } catch (...) {
                failure = std::current_exception();
            }
            if (removed) {
                co_return *removed;
            }
            (void)co_await context.redis().del(key);
            if (failure) {
                std::rethrow_exception(failure);
            }
            LOG_INFO << "edge firmware upload directory busy, recovery retry scheduled: directory=" << directory.string();
            if (co_await ruvia::sleep_for(context.worker(), kUploadRecoveryRetry, context.stop_token()) != ruvia::timer_sleep_result::elapsed) {
                co_return 0;
            }
        }
    }

    template <typename Context>
    ruvia::task<void> finishFirmwareUpload(Context& c, std::string_view nodeId, const FirmwareUploadBody& body, const std::filesystem::path& uploadedPath, std::string_view hash, std::int64_t bytes) {
        const auto directory = co_await prepareFirmwareUpload(c, nodeId);
        const auto source = uploadedPath.lexically_normal();
        if (source.empty() || source.parent_path() != directory ||
            source.extension() != ".upload" || !service::common::isUuid(source.stem().string()) ||
            hash.size() != 64 || bytes != body.get<"sizeBytes">().value_) {
            service::common::fail(17017, "固件上传尚未完成", 400);
        }
        std::error_code error;
        if (std::filesystem::file_size(source, error) != static_cast<std::uint64_t>(bytes) || error) {
            service::common::fail(17017, "固件大小校验失败", 400);
        }
        bool stored = false;
        std::exception_ptr failure;
        try {
            auto transaction = co_await c.db().begin_transaction();
            co_await lockFirmwareStorage(transaction);
            auto storageId = co_await findReusableFirmware(transaction, hash, bytes);
            if (storageId.empty()) {
                storageId = source.stem().string();
                const auto destination = directory / (storageId + ".bin");
                std::filesystem::rename(source, destination, error);
                if (error) {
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
                queryValues.row({ ruvia::db_expr(ruvia::db_expr::value(storageId)).cast(Type::uuid), ruvia::db_expr::value(""), ruvia::db_expr::value(fileName), ruvia::db_expr::value(storagePath), ruvia::db_expr::value(hash), ruvia::db_expr(ruvia::db_expr::value(bytes)).cast(Type::big_int), ruvia::db_expr::value(""), ruvia::db_expr(ruvia::db_expr::value(c.userId)).cast(Type::uuid) });
                queryBuilder.insert_from(queryColumns, queryValues.query());
                (void)co_await queryBuilder.execute();
            }
            auto request = co_await createFirmwareTask(c, transaction, nodeId, storageId, body.get<"keepSettings">()->value_);
            co_await transaction.commit();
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
    ruvia::task<debug::EventResult> authenticateDebugConnection(debug::EventContext& c, const DebugAuthenticationBody& body) {
        const auto revision = c.identity.revision;
        const auto token = body.get<"token">().view();
        const auto principal = service::middleware::authPort(c).verifyAccessToken(c.connection, token);
        if (principal.state != service::middleware::AccessTokenState::valid) {
            const bool expired = principal.state == service::middleware::AccessTokenState::expired;
            throw debug::EventError(expired ? 11005 : 11006, expired ? "登录已过期" : "登录令牌无效");
        }
        c.userId = principal.userId;
        (void)co_await service::middleware::authPort(c).currentUserSnapshot(c);
        if (c.stop.stop_requested() || c.identity.revision != revision) {
            throw debug::EventError(10002, "认证操作已取消或会话已变更");
        }
        c.identity.accessToken.assign(token);
        ++c.identity.revision;
        co_return debug::EventResult{ "null", {}, true };
    }

    ruvia::task<debug::EventResult> openSerial(debug::EventContext& c, const NodeSerialOpenInput& body) {
        if (c.resources.size() >= 8) {
            throw debug::EventError(17021, "当前连接的调试会话过多");
        }
        const auto session = std::make_shared<debug::SerialSession>(service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()), c.userId, std::string(body.get<"id">().view()), c.identity.connectionId);
        const auto key = "serial:" + session->id;
        c.resources.emplace(key, session);
        c.bindLifetime(session->lifetime);
        std::exception_ptr failure;
        try {
            co_await requireNodeCapability(c, session->node, "serialDebug", "串口调试");
            const std::string path(body.get<"path">().view());
            if (!path.starts_with("/dev/") || path.find_first_of("\r\n") != std::string::npos) {
                service::common::fail(17021, "串口路径无效", 400);
            }
            ruvia::db_query port;
            auto portBuilder = c.db().template repository<entities::EdgeNodeSerialEntity>().query_builder();
            portBuilder.select({ { "available", ruvia::db_expr::column(entities::EdgeNodeSerialEntity::column_name<"available">()) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeSerialEntity::column_name<"node_id">()), Op::equal, ruvia::db_expr(ruvia::db_expr::value(session->node)).cast(Type::uuid))).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeSerialEntity::column_name<"path">()), Op::equal, ruvia::db_expr::value(path))).owned()));
            const auto rows = co_await portBuilder.get_raw_many();
            if (rows.empty() || !rows.front()[0].template as<bool>().value_or(false)) {
                service::common::fail(17021, "节点串口不存在或不可用", 409);
            }
            const auto result = co_await serialOperation(c, session->node, session->id, session->connection, "serial-open", [&path](service::message::serial_debug::Request& request) {
                request.set<"path">(path);
            });
            const auto parsed = [&c, &result] {
                try {
                    return std::move(ruvia::parse_json<service::message::serial_debug::OpenReply>(result)).take_value();
                } catch (const std::invalid_argument&) {
                    service::common::fail(17021, "串口会话响应无效", 502);
                }
            }();
            if (parsed.get<"id">().view() != session->id) {
                service::common::fail(17021, "串口会话响应无效", 502);
            }
            if (c.stop.stop_requested()) {
                throw debug::EventError(17021, "串口打开已取消");
            }
            co_return debug::EventResult{ result };
        } catch (...) {
            failure = std::current_exception();
        }
        session->lifetime.request_stop();
        c.stop = {};
        co_await releaseResource(c, key, *session);
        std::rethrow_exception(failure);
    }

    ruvia::task<debug::EventResult> sendSerialCommand(debug::EventContext& c, const NodeSerialCommandInput& body) {
        const auto payload = std::move(ruvia::json_value::parse(c.request.data)).take_value();
        const auto command = payload.get<ruvia::json_value>("command").value();
        if (!command || command->view().size() > 4096) {
            throw debug::EventError(10001, "串口指令过大");
        }
        const auto session = serialSession(c, body.get<"id">().view(), body.get<"sessionId">().view());
        c.bindLifetime(session->lifetime);
        (void)co_await serialOperation(c, session->node, session->id, session->connection, "serial-command", [&command](service::message::serial_debug::Request& request) {
            request.set<"command">(*command);
        });
        co_return debug::EventResult{};
    }

    ruvia::task<debug::EventResult> serialEvents(debug::EventContext& c, const NodeSerialSessionInput& body) {
        const auto session = serialSession(c, body.get<"id">().view(), body.get<"sessionId">().view());
        c.bindLifetime(session->lifetime);
        if (!c.state.has_value()) {
            c.state.emplace<std::int64_t>(0);
        }
        auto& cursor = std::any_cast<std::int64_t&>(c.state);
        const auto after = cursor;
        const auto result = co_await serialOperation(c, session->node, session->id, session->connection, "serial-events", [after](service::message::serial_debug::Request& request) {
            request.set<"after">(after);
        });
        const auto parsed = [&c, &result] {
            try {
                return std::move(ruvia::parse_json<service::message::serial_debug::EventsReply>(result)).take_value();
            } catch (const std::invalid_argument&) {
                service::common::fail(17021, "串口事件响应无效", 502);
            }
        }();
        if (parsed.get<"cursor">().value_ < cursor) {
            service::common::fail(17021, "串口事件响应无效", 502);
        }
        cursor = parsed.get<"cursor">().value_;
        co_return debug::EventResult{ result, service::message::serial_debug::eventTopic(session->node, session->id), false, session->lifetime.token() };
    }

    ruvia::task<debug::EventResult> closeSerial(debug::EventContext& c, const NodeSerialSessionInput& body) {
        const auto key = "serial:" + std::string(body.get<"sessionId">().view());
        if (!c.resources.contains(key)) {
            co_return debug::EventResult{};
        }
        const auto session = serialSession(c, body.get<"id">().view(), body.get<"sessionId">().view());
        session->lifetime.request_stop();
        co_await session->close(c);
        c.resources.erase(key);
        co_return debug::EventResult{};
    }

    ruvia::task<debug::EventResult> openTerminal(debug::EventContext& c, const TerminalOpenInput& body) {
        if (c.resources.size() >= 8) {
            throw debug::EventError(17018, "当前连接的调试会话过多");
        }
        const auto session = std::make_shared<debug::TerminalSession>(service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()), c.userId, std::string(body.get<"id">().view()), c.identity.connectionId, static_cast<unsigned>(body.get<"columns">().value_), static_cast<unsigned>(body.get<"rows">().value_));
        const auto key = "terminal:" + session->id;
        c.resources.emplace(key, session);
        c.bindLifetime(session->lifetime);
        std::exception_ptr failure;
        try {
            ruvia::db_query query;
            auto queryBuilder = c.db().template repository<entities::EdgeNodeEntity>().query_builder();
            queryBuilder.select({ { "enrollment_status", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"enrollment_status">()) }, { "capability", booleanText(query, db::jsonText(query, ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"capability">()), "terminal")) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()), Op::equal, ruvia::db_expr(ruvia::db_expr::value(session->node)).cast(Type::uuid))).owned())).limit(1);
            const auto nodes = co_await queryBuilder.get_raw_many();
            if (nodes.empty()) {
                service::common::fail(17001, "边缘节点不存在", 404);
            }
            if (nodes.front()[0].value().value_or(std::string_view{}) != "approved" ||
                !nodes.front()[1].template as<bool>().value_or(false)) {
                service::common::fail(17018, "节点未检测到 ttyd", 409);
            }
            if (!co_await c.redis().get(service::message::edge::sessionKey(session->node))) {
                service::common::fail(17019, "节点当前离线", 409);
            }
            const auto reply = co_await terminalOperation(c, session->node, session->id, session->connection, "terminal-open", [&session](service::message::terminal::Request& request) {
                request.set<"columns">(session->columns).set<"rows">(session->rows);
            });
            const auto parsed = [&c, &reply] {
                try {
                    return std::move(ruvia::parse_json<service::message::terminal::OpenReply>(reply)).take_value();
                } catch (const std::invalid_argument&) {
                    throw debug::EventError(17018, "终端打开已取消或响应无效");
                }
            }();
            if (c.stop.stop_requested() || parsed.get<"id">().view() != session->id) {
                throw debug::EventError(17018, "终端打开已取消或响应无效");
            }
            co_return debug::EventResult{ "{\"id\":" + service::utils::jsonQuoted(session->id) + "}" };
        } catch (...) {
            failure = std::current_exception();
        }
        session->lifetime.request_stop();
        c.stop = {};
        co_await releaseResource(c, key, *session);
        std::rethrow_exception(failure);
    }

    ruvia::task<debug::EventResult> terminalEvents(debug::EventContext& c, const TerminalSessionInput& body) {
        const auto session = terminalSession(c, body);
        if (!c.state.has_value()) {
            if (!session->outputSubscription.expired()) {
                throw debug::EventError(17018, "终端已有输出订阅");
            }
            const auto subscription = std::make_shared<std::string>(c.request.id);
            session->outputSubscription = subscription;
            c.state = debug::TerminalOutputCursor{ subscription };
        }
        auto& cursor = std::any_cast<debug::TerminalOutputCursor&>(c.state);
        const auto reply = co_await terminalOperation(c, session->node, session->id, session->connection, "terminal-events", [&cursor](service::message::terminal::Request& request) {
            request.set<"after">(cursor.sequence).set<"ready">(cursor.ready).set<"closed">(cursor.closed);
        });
        const auto parsed = [&c, &reply] {
            try {
                return std::move(ruvia::parse_json<service::message::terminal::EventsReply>(reply)).take_value();
            } catch (const std::invalid_argument&) {
                throw debug::EventError(17018, "终端输出响应无效");
            }
        }();

        for (const auto& event : parsed.get<"events">()) {
            const auto kind = event.get<"kind">().view();
            if (kind == "ready") {
                cursor.ready = true;
            } else if (kind == "close") {
                cursor.closed = true;
            } else if (kind == "data" && event.get<"sequence">()) {
                cursor.sequence = std::max(cursor.sequence, event.get<"sequence">()->value_);
            }
        }
        co_return debug::EventResult{ reply, service::message::terminal::terminalEventTopic(session->node, session->id), false, session->lifetime.token(), parsed.get<"more">().value_, true };
    }

    ruvia::task<debug::EventResult> writeTerminal(debug::EventContext& c, const TerminalWriteInput& body) {
        const auto session = terminalSession(c, body);
        if (session->writing) {
            throw debug::EventError(17018, "上一笔终端输入尚未确认");
        }
        session->writing = true;
        std::exception_ptr failure;
        try {
            co_await writeTerminalInput(c, *session, body.get<"content">().view());
        } catch (...) {
            failure = std::current_exception();
        }
        session->writing = false;
        if (failure) {
            session->lifetime.request_stop();
            c.stop = {};
            co_await releaseResource(c, "terminal:" + session->id, *session);
            std::rethrow_exception(failure);
        }
        co_return debug::EventResult{};
    }

    ruvia::task<debug::EventResult> resizeTerminal(debug::EventContext& c, const TerminalResizeInput& body) {
        const auto session = terminalSession(c, body);
        session->columns = static_cast<unsigned>(body.get<"columns">().value_);
        session->rows = static_cast<unsigned>(body.get<"rows">().value_);
        (void)co_await terminalOperation(c, session->node, session->id, session->connection, "terminal-resize", [&session](service::message::terminal::Request& request) {
            request.set<"columns">(session->columns).set<"rows">(session->rows);
        });
        co_return debug::EventResult{};
    }

    ruvia::task<debug::EventResult> keepTerminalAlive(debug::EventContext& c, const TerminalSessionInput& body) {
        const auto session = terminalSession(c, body);
        (void)co_await terminalOperation(c, session->node, session->id, session->connection, "terminal-keepalive", [&session](service::message::terminal::Request& request) {
            request.set<"columns">(session->columns).set<"rows">(session->rows);
        });
        co_return debug::EventResult{};
    }

    ruvia::task<debug::EventResult> acknowledgeTerminalOutput(debug::EventContext& c, const TerminalAckInput& body) {
        const auto session = terminalSession(c, body);
        (void)co_await terminalOperation(c, session->node, session->id, session->connection, "terminal-output-ack", [&body](service::message::terminal::Request& request) {
            request.set<"sequence">(body.get<"sequence">().value_);
        });
        co_return debug::EventResult{};
    }

    ruvia::task<debug::EventResult> closeTerminal(debug::EventContext& c, const TerminalSessionInput& body) {
        const auto key = "terminal:" + std::string(body.get<"sessionId">().view());
        if (!c.resources.contains(key)) {
            co_return debug::EventResult{};
        }
        const auto session = terminalSession(c, body);
        session->lifetime.request_stop();
        c.stop = {};
        co_await session->close(c);
        c.resources.erase(key);
        co_return debug::EventResult{};
    }

    template <typename Context, typename Fill = void (*)(service::message::serial_debug::Request&)>
    ruvia::task<std::string> serialOperation(Context& c, std::string_view nodeId, std::string_view sessionId, std::string_view connectionId, std::string_view operation, Fill fill = [](service::message::serial_debug::Request&) {
    }) {
        if (!service::common::isUuid(connectionId) ||
            (!sessionId.empty() && !service::common::isUuid(sessionId))) {
            service::common::fail(17021, "串口会话身份无效", 400);
        }
        service::message::serial_debug::Request request{};
        request.template set<"nodeId">(nodeId).template set<"userId">(c.userId).template set<"connectionId">(connectionId).template set<"sessionId">(sessionId);
        fill(request);
        co_return co_await service::utils::callRpc(c, "edge-serial", operation, service::message::rpc::encode(request));
    }

    template <typename Context, typename Fill = void (*)(service::message::terminal::Request&)>
    ruvia::task<std::string> terminalOperation(Context& c, std::string_view nodeId, std::string_view sessionId, std::string_view connectionId, std::string_view operation, Fill fill = [](service::message::terminal::Request&) {
    }) {
        service::message::terminal::Request request{};
        request.template set<"nodeId">(nodeId).template set<"sessionId">(sessionId).template set<"connectionId">(connectionId).template set<"userId">(c.userId);
        fill(request);
        co_return co_await service::utils::callRpc(c, "edge-terminal", operation, service::message::rpc::encode(request));
    }

    template <typename Context>
    ruvia::task<LogsDto> logSnapshot(Context& c, std::string_view nodeId, const LogsQuery& query) {
        co_await requireNodeCapability(c, nodeId, "logs", "节点日志");
        LogsDto output{};
        ruvia::boxed_array<LogLineDto> lines{};
        const auto payload = co_await c.redis().get(service::message::edge::logSnapshotKey(nodeId));
        if (payload) {
            entities::NodeResultRecord snapshot{ std::string(payload->data(), payload->size()) };
            module_pb::LogResult result;
            if (!result.ParseFromArray(snapshot.protobufBytes.data(), static_cast<int>(snapshot.protobufBytes.size()))) {
                service::common::fail(17020, "节点日志快照解析失败", 502);
            }
            const auto limit = std::clamp<std::int64_t>(query.get<"limit">().value_or(48), 1, 48);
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
        co_await requireNodeCapability(c, nodeId, "logs", "节点日志");
        const auto session = co_await c.redis().get(service::message::edge::sessionKey(nodeId));
        if (!session) {
            service::common::fail(17019, "节点当前离线", 409);
        }

        const auto requestId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        module_pb::LogRequest request;
        std::uint8_t bytes[16]{};
        if (!service::common::uuidBytes(requestId, bytes)) {
            service::common::fail(17020, "日志请求 ID 无效", 500);
        }
        request.set_request_id(binary(bytes, sizeof(bytes)));
        const auto limit = query.get<"limit">().value_or(48);
        if (limit < 1 || limit > 48) {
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
        const auto payload = co_await requestNodeResult(c, nodeId, "request-logs", request, service::message::edge::logResultKey(requestId));
        if (!payload) {
            service::common::fail(17020, "节点日志请求超时", 504);
        }
        module_pb::LogResult result;
        if (!result.ParseFromArray(payload->protobufBytes.data(), static_cast<int>(payload->protobufBytes.size()))) {
            service::common::fail(17020, "节点日志回包解析失败", 502);
        }
        if (!result.success()) {
            service::common::fail(17020, result.message(), 502);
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
        module_pb::ModbusGatewayRequest request;
        if (settings) {
            const auto& name = settings->template get<"interfaceName">();
            if (!isUciSectionName(name)) {
                service::common::fail(17003, "请选择有效的 OpenWrt 逻辑接口", 400);
            }
            const auto unitId = settings->template get<"unitId">().value_or(1);
            if (unitId < 1 || unitId > 247) {
                service::common::fail(17003, "从站 ID 必须在 1 - 247 之间", 400);
            }
            request.mutable_settings()->set_enabled(settings->template get<"enabled">().value_);
            request.mutable_settings()->set_port(static_cast<std::uint32_t>(settings->template get<"port">().value_));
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
        co_await requireNodeCapability(c, nodeId, "modbusGatewayOrder", "Modbus 网关拖拽排序（请升级节点固件）");
        std::uint8_t digest[32]{};
        if (!hex(body.template get<"expectedDigest">().view(), digest, sizeof(digest))) {
            service::common::fail(17020, "映射版本无效", 400);
        }
        std::string addresses;
        std::set<std::int64_t> unique;
        for (const auto& item : body.template get<"addresses">()) {
            const auto address = item.value_;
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
            service::common::fail(17020, "节点未确认应用寄存器排序，请重新读取映射表", 502);
        }
    }

    template <typename Context>
    ruvia::task<ModbusGatewayPointsDto> modbusGatewayPoints(Context& c, std::string_view nodeId, const ModbusGatewayPointsQuery& query) {
        const auto page = query.template get<"page">().value_or(1);
        const auto pageSize = query.template get<"pageSize">().value_or(8);
        module_pb::ModbusGatewayRequest request;
        request.set_include_points(true);
        request.set_offset(static_cast<std::uint32_t>((page - 1) * pageSize));
        request.set_limit(static_cast<std::uint32_t>(pageSize));
        const auto result = co_await requestGateway(c, nodeId, request);
        if (result.offset() != request.offset() || result.points_size() > pageSize) {
            service::common::fail(17020, "节点映射表分页回包无效", 502);
        }
        ModbusGatewayPointsDto output{};
        ruvia::boxed_array<ModbusGatewayPointDto> rows{};
        for (const auto& point : result.points()) {
            if (point.device_id().size() != 16) {
                service::common::fail(17020, "节点映射表设备身份无效", 502);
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
        output.template set<"mappingDigest">(service::utils::hexEncode(reinterpret_cast<const unsigned char*>(result.mapping_digest().data()), result.mapping_digest().size()));
        output.template set<"orderSupported">(result.order_supported());
        co_return output;
    }

    template <typename Context>
    ruvia::task<void> setLogLevel(Context& c, std::string_view nodeId, const LogLevelBody& body) {
        co_await requireNodeCapability(c, nodeId, "logs", "节点日志");
        const auto session = co_await c.redis().get(service::message::edge::sessionKey(nodeId));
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
            service::common::fail(17020, "日志请求 ID 无效", 500);
        }
        request.set_request_id(binary(bytes, sizeof(bytes)));
        request.set_level(level);
        const auto payload = co_await requestNodeResult(c, nodeId, "set-log-level", request, service::message::edge::logLevelResultKey(requestId));
        if (!payload) {
            service::common::fail(17020, "节点日志等级请求超时", 504);
        }
        module_pb::LogLevelResult result;
        if (!result.ParseFromArray(payload->protobufBytes.data(), static_cast<int>(payload->protobufBytes.size()))) {
            service::common::fail(17020, "节点日志等级回包解析失败", 502);
        }
        if (!result.success()) {
            service::common::fail(17020, result.message(), 502);
        }
        const auto currentLevel = result.level().empty() ? level : result.level();
        ruvia::db_query update;
        const auto logPath = ruvia::db_expr::array({ ruvia::db_expr(ruvia::db_expr::value("log")).cast(ruvia::db_data_type::text) });
        const auto levelPath = ruvia::db_expr::array({ ruvia::db_expr(ruvia::db_expr::value("log")).cast(ruvia::db_data_type::text), ruvia::db_expr(ruvia::db_expr::value("level")).cast(ruvia::db_data_type::text) });
        const auto withLog = ruvia::db_expr::call("jsonb_set", { ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"status">()), logPath, ruvia::db_expr::coalesce({ db::jsonValue(update, ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"status">()), "log"), ruvia::db_expr(ruvia::db_expr::value("{}")).cast(ruvia::db_data_type::jsonb) }), ruvia::db_expr(ruvia::db_expr::value(true)).cast(ruvia::db_data_type::boolean) });
        const auto withLevel = ruvia::db_expr::call("jsonb_set", { withLog, levelPath, ruvia::db_expr::call("to_jsonb", { ruvia::db_expr(ruvia::db_expr::value(currentLevel)).cast(ruvia::db_data_type::text) }), ruvia::db_expr(ruvia::db_expr::value(true)).cast(ruvia::db_data_type::boolean) });
        auto updateBuilder = c.db().template repository<entities::EdgeNodeEntity>().update_builder();
        updateBuilder.set({ entities::EdgeNodeEntity::column_name<"status">(), withLevel }).set({ entities::EdgeNodeEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()), ruvia::db_binary_operator::equal, ruvia::db_expr(ruvia::db_expr::value(nodeId)).cast(ruvia::db_data_type::uuid))).owned()));
        (void)co_await updateBuilder.execute();
    }

  private:
    using Op = ruvia::db_binary_operator;
    using Unary = ruvia::db_unary_operator;
    using Ids = service::message::live::ChangeSet::Ids;

    template <typename Context>
    static ruvia::task<module_pb::ModbusGatewayResult> requestGateway(Context& c, std::string_view nodeId, module_pb::ModbusGatewayRequest request) {
        ruvia::db_query query;
        const auto capability = ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"capability">());
        auto node = c.db().template repository<entities::EdgeNodeEntity>().query_builder();
        node.select({ { "enrollment_status", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"enrollment_status">()) }, { "gateway", booleanText(query, db::jsonText(query, capability, "modbusGateway")) }, { "config", booleanText(query, db::jsonText(query, capability, "modbusGatewayConfig")) } })
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()), Op::equal, ruvia::db_expr(ruvia::db_expr::value(nodeId)).cast(Type::uuid))).owned()))
            .limit(1);
        const auto rows = co_await node.get_raw_many();
        if (rows.empty()) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        if (rows.front()[0].value().value_or("") != "approved") {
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
            auto network = c.db().template repository<entities::EdgeNodeNetworkEntity>().query_builder();
            network.select({ { "name", ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"name">()) } })
                .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"node_id">()), Op::equal, ruvia::db_expr(ruvia::db_expr::value(nodeId)).cast(Type::uuid))).owned()))
                .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"name">()), Op::equal, ruvia::db_expr(ruvia::db_expr::value(std::string_view(request.settings().interface_name()))).cast(Type::text))).owned()))
                .limit(1);
            if ((co_await network.get_raw_many()).empty()) {
                service::common::fail(17003, "监听接口必须是节点已存在的 OpenWrt 逻辑接口", 400);
            }
        }
        if (!co_await c.redis().get(service::message::edge::sessionKey(nodeId))) {
            service::common::fail(17019, "节点当前离线", 409);
        }
        const auto requestId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        std::uint8_t bytes[16]{};
        if (!service::common::uuidBytes(requestId, bytes)) {
            service::common::fail(17020, "网关请求 ID 无效", 500);
        }
        request.set_request_id(binary(bytes, sizeof(bytes)));
        const auto payload = co_await requestNodeResult(c, nodeId, service::message::edge::kModbusGatewayOperation, request, service::message::edge::modbusGatewayResultKey(c.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, nodeId, requestId));
        if (!payload) {
            service::common::fail(17020, "网关配置请求超时，请重新读取节点配置确认结果", 504);
        }
        module_pb::ModbusGatewayResult result;
        if (!result.ParseFromArray(payload->protobufBytes.data(), static_cast<int>(payload->protobufBytes.size())) || !result.has_settings()) {
            service::common::fail(17020, "网关配置回包解析失败", 502);
        }
        if (!result.success()) {
            service::common::fail(17020, result.message(), 502);
        }
        const auto unitId = result.settings().unit_id();
        if (unitId == 0 && !configSupported) {
            // Legacy firmware has no unit_id field and always listens as Unit ID 1.
            result.mutable_settings()->set_unit_id(1);
        } else if (unitId < 1 || unitId > 247) {
            service::common::fail(17020, "节点返回的 Modbus 网关从站 ID 无效", 502);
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
            auto subscription = c.redis().with_options({ .timeout_ = remaining }).subscription();
            co_await debug::confirmSubscription(subscription, key);
            if (!requested) {
                co_await queueControl(c, nodeId, operation, request);
                requested = true;
            }
            bool disconnected = false;
            for (;;) {
                if (const auto payload = co_await c.redis().get(key)) {
                    result.emplace(entities::NodeResultRecord{ std::string(payload->data(), payload->size()) });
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
                if (const auto payload = co_await c.redis().get(key)) {
                    result.emplace(entities::NodeResultRecord{ std::string(payload->data(), payload->size()) });
                }
            }
            (void)co_await c.redis().del(key);
        }
        co_return result;
    }

    // Terminal input in 4 KiB chunks. Waits for the node's input
    // acknowledgement of each chunk before sending the next one.
    ruvia::task<void> writeTerminalInput(debug::EventContext& c, debug::TerminalSession& session, std::string_view encoded) {
        std::string bytes;
        try {
            bytes = service::utils::decode_base64(encoded, 16384);
        } catch (const service::utils::base64_decode_error&) {
            service::common::fail(17018, "终端输入编码无效", 400);
        }
        for (std::size_t offset = 0; offset < bytes.size(); offset += 4096) {
            if (c.stop_token().stop_requested()) {
                service::common::fail(17018, "终端输入已取消", 409);
            }
            const auto part = std::string_view(bytes).substr(offset, std::min<std::size_t>(4096, bytes.size() - offset));
            const auto next = ++session.inputSequence;
            if (next > 9007199254740991ULL) {
                service::common::fail(17018, "终端输入序号已耗尽", 409);
            }
            const auto content = service::utils::encode_base64(part);
            co_await writeTerminalChunk(c, session, content, next);
        }
    }

    ruvia::task<void> writeTerminalChunk(debug::EventContext& c, debug::TerminalSession& session, const std::string& content, std::uint64_t next) {
        const auto topic = service::message::terminal::terminalAckTopic(session.node, session.id);
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
        bool sent = false;
        for (;;) {
            if (c.stop_token().stop_requested()) {
                service::common::fail(17018, "终端输入已取消", 409);
            }
            const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
            if (remaining.count() <= 0) {
                if (sent && co_await terminalInputAcknowledged(c, session, next)) {
                    co_return;
                }
                service::common::fail(17018, "终端输入确认超时", 504);
            }
            auto acknowledged = c.redis().with_options({ .timeout_ = remaining }).subscription();
            co_await debug::confirmSubscription(acknowledged, topic);
            if (!sent) {
                (void)co_await terminalOperation(c, session.node, session.id, session.connection, "terminal-write", [&content, next](service::message::terminal::Request& request) {
                    request.set<"content">(content).set<"sequence">(static_cast<std::int64_t>(next));
                });
                sent = true;
            }
            for (;;) {
                if (co_await terminalInputAcknowledged(c, session, next)) {
                    co_return;
                }
                try {
                    if (!co_await acknowledged.read()) {
                        service::common::fail(17018, "终端输入已取消", 409);
                    }
                } catch (const ruvia::redis_error& error) {
                    if (error.code() != ruvia::backend_error_code::io_error &&
                        error.code() != ruvia::backend_error_code::timeout) {
                        throw;
                    }
                    LOG_DEBUG << "edge terminal input subscription interrupted: " << error.what();
                    break;
                }
            }
        }
    }

    ruvia::task<bool> terminalInputAcknowledged(debug::EventContext& c, const debug::TerminalSession& session, std::uint64_t sequence) {
        const auto reply = co_await terminalOperation(c, session.node, session.id, session.connection, "terminal-input-status", [sequence](service::message::terminal::Request& request) {
            request.set<"sequence">(static_cast<std::int64_t>(sequence));
        });
        const auto status = [&c, &reply] {
            try {
                return std::move(ruvia::parse_json<service::message::terminal::InputStatusReply>(reply)).take_value();
            } catch (const std::invalid_argument&) {
                service::common::fail(17018, "终端确认格式无效", 502);
            }
        }();

        co_return status.get<"acknowledged">().value_;
    }

    template <typename Body>
    static std::shared_ptr<debug::TerminalSession> terminalSession(debug::EventContext& c, const Body& body) {
        const auto found = c.resources.find("terminal:" + std::string(body.template get<"sessionId">().view()));
        const auto session = found == c.resources.end() ? nullptr : std::dynamic_pointer_cast<debug::TerminalSession>(found->second);
        if (!session || session->owner != c.userId || session->node != body.template get<"id">().view() || session->lifetime.stop_requested()) {
            throw debug::EventError(17018, "终端已结束或不属于当前连接");
        }
        c.bindLifetime(session->lifetime);
        return session;
    }

    static std::shared_ptr<debug::SerialSession> serialSession(debug::EventContext& c, std::string_view node, std::string_view id) {
        const auto found = c.resources.find("serial:" + std::string(id));
        const auto session = found == c.resources.end() ? nullptr : std::dynamic_pointer_cast<debug::SerialSession>(found->second);
        if (!session || session->owner != c.userId || session->node != node || session->lifetime.stop_requested()) {
            throw debug::EventError(17021, "串口会话已结束或不属于当前连接");
        }
        return session;
    }

    // Closes a resource after its operation failed. A failed close keeps the
    // stopped resource registered so connection cleanup retries it; collector
    // leases bound the remote state after process failure.
    static ruvia::task<void> releaseResource(debug::EventContext& c, const std::string& key, debug::ConnectionResource& resource) {
        try {
            co_await resource.close(c);
            c.resources.erase(key);
        } catch (const std::exception& error) {
            LOG_WARN << "edge debug resource " << key << " close failed: " << error.what();
        }
    }

    static std::vector<ruvia::db_expr> uuidList(ruvia::db_query& query, const Ids& ids) {
        std::vector<ruvia::db_expr> values;
        for (const auto& id : ids) {
            if (service::common::isUuid(id)) {
                values.push_back(ruvia::db_expr(ruvia::db_expr::value(id)).cast(Type::uuid));
            }
        }
        return values;
    }

    template <typename Context, typename Query>
    static ruvia::task<ruvia::boxed_array<EdgeNodeDto>> nodeRows(Context& c, const Query& query) {
        const auto rows = co_await query.get_raw_many();
        ruvia::boxed_array<EdgeNodeDto> nodes{};
        for (const auto& row : rows) {
            auto& node = nodes.emplace_back();
            co_await fillNode(c, node, row);
        }
        co_return nodes;
    }

    using Type = ruvia::db_data_type;

    // PostgreSQL foreign_key_violation。
    static constexpr std::string_view kForeignKeyViolation = "23503";
    // 恢复认领只需覆盖同一进程实例内各 Worker 的启动窗口；过期仅用于清理键。
    static constexpr std::chrono::milliseconds kUploadRecoveryClaimTtl = std::chrono::hours(24);
    // 上传目录锁被占用时重新认领恢复的间隔；共享锁只覆盖创建暂存文件的瞬间。
    static constexpr std::chrono::milliseconds kUploadRecoveryRetry{ 200 };

    template <typename Context>
    static ruvia::task<void> scheduleFirmwareCleanup(Context& c, std::string_view stage) {
        try {
            (void)co_await service::utils::callRpc(c, service::message::edge::firmware::kRpcComponent, service::message::edge::firmware::kScheduleCleanupOperation, std::string{});
        } catch (const std::exception& error) {
            // 回收由下一次固件事件或进程重启时重算；调度失败不改变已完成的业务结果。
            LOG_WARN << "edge firmware cleanup schedule failed: stage=" << stage << " error=" << error.what();
        }
    }

    template <typename Context, typename Request>
    static ruvia::task<void> queueControl(Context& context, std::string_view nodeId, std::string_view operation, const Request& request) {
        std::string requestPayload;
        if (!request.SerializeToString(&requestPayload)) {
            service::common::fail(17005, "边缘命令编码失败", 500);
        }
        (void)co_await service::utils::callRpc(context, "edge", operation, service::message::rpc::encodeLinePair(nodeId, requestPayload));
    }

    template <typename Context, typename Database>
    static ruvia::task<IoStateDto> loadIoState(Context& c, Database& database, std::string_view nodeId, std::string* validatedSession = nullptr) {
        using Node = entities::EdgeNodeEntity;
        using Binding = service::device::entities::ExternalIoBindingEntity;
        using Device = service::device::entities::DeviceEntity;
        using Task = entities::EdgeTaskEntity;
        using State = entities::IoStateEntity;
        ruvia::db_find_options nodeOptions;
        nodeOptions.where_ = Node::column<"id">() == nodeId;
        const auto node = co_await database.template repository<Node>().find_one(nodeOptions);
        if (!node) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        if (node->template get<"enrollment_status">() != "approved") {
            service::common::fail(17002, "边缘节点尚未批准注册", 409);
        }
        const auto capability = std::move(ruvia::parse_json<CapabilityDto>(node->template get<"capability">())).take_value();
        const auto session = co_await c.redis().get(service::message::edge::sessionKey(nodeId));
        const auto storedJson = co_await c.redis().get(service::message::edge::ioStateKey(nodeId));
        const auto stored = storedJson ? std::optional(std::move(ruvia::parse_json<State>(std::string_view(*storedJson))).take_value()) : std::nullopt;
        const bool ioSupported = capability.template get<"externalIo">() && capability.template get<"externalIo">()->template get<"supported">().value_or(false);
        const bool current = ioSupported && session && stored && stored->template get<"session">().view() == std::string_view(*session);
        if (validatedSession && current) {
            *validatedSession = *session;
        }
        service::message::edge::IoSnapshot snapshot{};
        if (stored) {
            snapshot = std::move(ruvia::parse_json<service::message::edge::IoSnapshot>(stored->template get<"snapshot">().view())).take_value();
        }
        std::map<std::string, std::vector<IoBindingDto>> bindings;
        ruvia::db_query query;
        auto bindingQuery = database.template repository<Binding>().query_builder("b");
        bindingQuery.select({ { "channel", Binding::column<"channel">().with_alias("b").to_expr() }, { "device", db::text(query, Binding::column<"device_id">().with_alias("b").to_expr()) }, { "name", Device::column<"name">().with_alias("d").to_expr() }, { "point", db::text(query, Binding::column<"point_id">().with_alias("b").to_expr()) } })
            .template join<Device>(ruvia::db_join_type::inner, "d", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(Device::column<"id">().with_alias("d").to_expr(), Op::equal, Binding::column<"device_id">().with_alias("b").to_expr())).owned()))
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(Binding::column<"node_id">().with_alias("b").to_expr(), Op::equal, ruvia::db_expr(ruvia::db_expr::value(nodeId)).cast(Type::uuid))).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, Device::column<"deleted_at">().with_alias("d").to_expr())).owned()));
        for (const auto& row : co_await bindingQuery.get_raw_many()) {
            IoBindingDto binding{};
            binding.template set<"deviceId">(row[1].value().value_or("")).template set<"deviceName">(row[2].value().value_or("")).template set<"pointId">(row[3].value().value_or(""));
            bindings[std::string(row[0].value().value_or(""))].push_back(std::move(binding));
        }
        ruvia::db_query documents;
        documents.select({ ruvia::db_expr(Task::column<"id">().to_expr()).as("id"), ruvia::db_expr(Task::column<"status">().to_expr()).as("status"), ruvia::db_expr(db::jsonText(documents, Task::column<"request">().to_expr(), "channel")).as("channel"), ruvia::db_expr(db::jsonText(documents, Task::column<"result">().to_expr(), "message")).as("message"), ruvia::db_expr(db::jsonText(documents, Task::column<"result">().to_expr(), "writeAckMissing")).as("uncertain"), ruvia::db_expr(Task::column<"updated_at">().to_expr()).as("updated_at"), ruvia::db_expr((Task::column<"status">() != std::string_view("succeeded") && Task::column<"status">() != std::string_view("failed")).expression(documents)).as("active") })
            .from(Task::table_name())
            .where(ruvia::db_predicate(ruvia::db_expr((Task::column<"node_id">() == nodeId && Task::column<"task_type">() == service::message::edge::kIoTaskType).expression(documents)).owned()));
        ruvia::db_query recent;
        const auto taskChannel = ruvia::db_expr::column("channel", "task");
        recent.select({ ruvia::db_expr(ruvia::db_expr::column("id", "task")), ruvia::db_expr(ruvia::db_expr::column("status", "task")), ruvia::db_expr(taskChannel), ruvia::db_expr(ruvia::db_expr::column("message", "task")), ruvia::db_expr(ruvia::db_expr::column("uncertain", "task")) })
            .distinct_on({ taskChannel })
            .from(documents, "task")
            .order_by(taskChannel)
            .add_order_by(ruvia::db_expr::column("active", "task"), ruvia::order_direction::desc)
            .add_order_by(ruvia::db_expr::column("updated_at", "task"), ruvia::order_direction::desc)
            .add_order_by(ruvia::db_expr::column("id", "task"), ruvia::order_direction::desc);
        const auto taskStatement = recent.compile(ruvia::db_driver::postgresql);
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
                        value.template set<"available">(channel.template get<"available">().value_or(false) && item.template get<"available">().value_).template set<"controllable">(channel.template get<"controllable">().value_or(false) && item.template get<"controllable">().value_);
                        if (item.template get<"value">()) {
                            value.template set<"value">(item.template get<"value">()->view());
                        }
                        break;
                    }
                }
            }
            ruvia::array<IoBindingDto> assigned{};
            for (auto& binding : bindings[std::string(name)]) {
                assigned.push_back(std::move(binding));
            }
            auto& row = rows.emplace_back();
            row.template set<"state">(std::move(value)).template set<"bindings">(std::move(assigned));
            for (const auto& task : tasks) {
                if (task[2].value().value_or("") != name) {
                    continue;
                }
                const auto status = task[1].value().value_or("");
                TaskDto taskDto{};
                taskDto.template set<"id">(task[0].value().value_or("")).template set<"taskType">(service::message::edge::kIoTaskType).template set<"status">(status).template set<"message">(task[3].value().value_or("")).template set<"uncertain">(task[4].value().value_or("") == "true");
                if (status != "succeeded" && status != "failed") {
                    row.template set<"pending">(taskDto);
                }
                row.template set<"lastControl">(std::move(taskDto));
            }
        }
        IoStateDto result{};
        result.template set<"online">(session.has_value()).template set<"current">(current).template set<"controlSupported">(ioSupported && capability.template get<"nodeIoControl">().value_or(false)).template set<"channels">(std::move(rows));
        if (stored) {
            result.template set<"observedAtMs">(stored->template get<"observed_at_ms">().value_);
        }
        co_return result;
    }

    static std::string binary(const std::uint8_t* data, std::size_t size) {
        return { reinterpret_cast<const char*>(data), size };
    }

    static ruvia::db_expr textDefault(ruvia::db_query& query, const ruvia::db_expr& value, std::string_view fallback = {}) {
        return ruvia::db_expr::coalesce({ value, ruvia::db_expr(ruvia::db_expr::value(fallback)).cast(Type::text) });
    }

    static ruvia::db_expr nullableText(ruvia::db_query& query, std::string_view value) {
        return ruvia::db_expr::null_if(ruvia::db_expr(ruvia::db_expr::value(value)).cast(Type::text), ruvia::db_expr(ruvia::db_expr::value("")).cast(Type::text));
    }

    static ruvia::db_expr booleanText(ruvia::db_query& query, const ruvia::db_expr& value) {
        const auto normalized = ruvia::db_expr::call("lower", { textDefault(query, value) });
        const auto trueValue = ruvia::db_expr(ruvia::db_expr::value(true)).cast(Type::boolean);
        const auto falseValue = ruvia::db_expr(ruvia::db_expr::value(false)).cast(Type::boolean);
        return ruvia::db_expr::case_when({ { ruvia::db_expr::binary(normalized, Op::equal, ruvia::db_expr(ruvia::db_expr::value("true")).cast(Type::text)), trueValue }, { ruvia::db_expr::binary(normalized, Op::equal, ruvia::db_expr(ruvia::db_expr::value("t")).cast(Type::text)), trueValue }, { ruvia::db_expr::binary(normalized, Op::equal, ruvia::db_expr(ruvia::db_expr::value("1")).cast(Type::text)), trueValue } }, falseValue);
    }

    static ruvia::db_expr safeBigInt(ruvia::db_query& query, const ruvia::db_expr& value, std::int64_t fallback) {
        const auto text = textDefault(query, value);
        const auto valid = ruvia::db_expr::binary(text, Op::regex, ruvia::db_expr(ruvia::db_expr::value("^-?[0-9]{1,18}$")).cast(Type::text));
        return ruvia::db_expr::coalesce({ ruvia::db_expr::case_when({ { valid, ruvia::db_expr(text).cast(Type::big_int) } }), ruvia::db_expr(ruvia::db_expr::value(fallback)).cast(Type::big_int) });
    }

    static ruvia::db_query selectedGroupIds(const ruvia::db_query& source, std::string_view rootId) {
        ruvia::db_query roots;
        roots.select(ruvia::db_expr(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">(), "root")))
            .from(entities::EdgeNodeGroupEntity::table_name(), "root")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">(), "root"), Op::equal, ruvia::db_expr(ruvia::db_expr::value(rootId)).cast(Type::uuid))).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(Unary::is_null, ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">(), "root"))).owned()));

        ruvia::db_query descendants;
        descendants.select(ruvia::db_expr(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">(), "child")))
            .from(entities::EdgeNodeGroupEntity::table_name(), "child")
            .join(ruvia::db_join_type::inner, "selected_group", ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"parent_id">(), "child"), Op::equal, ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">(), "parent")), "parent")
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(Unary::is_null, ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">(), "child"))).owned()));
        roots.combine(ruvia::db_set_operation::union_all, descendants);

        ruvia::db_query result;
        result.with("selected_group", roots, { .recursive_ = true })
            .select(ruvia::db_expr(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">())))
            .from("selected_group");
        return result;
    }

    static void applyNodeFilters(auto& target, ruvia::db_query& query, const std::optional<std::string>& keyword, const std::optional<std::string>& status, const std::optional<std::string>& groupId) {
        std::vector<ruvia::db_expr> predicates;
        if (keyword && !keyword->empty()) {
            const auto pattern = "%" + *keyword + "%";
            const auto nodeImei = ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"imei">(), "node"), Op::i_like, ruvia::db_expr::value(pattern));
            const auto nodeName = ruvia::db_expr::binary(textDefault(query, ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"name">(), "node")), Op::i_like, ruvia::db_expr::value(pattern));
            const auto groupName = ruvia::db_expr::binary(textDefault(query, ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"name">(), "group_item")), Op::i_like, ruvia::db_expr::value(pattern));
            const auto model = ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"model">(), "node"), Op::i_like, ruvia::db_expr::value(pattern));
            predicates.emplace_back(ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::binary(nodeImei, Op::or_, nodeName), Op::or_, groupName), Op::or_, model));
        }
        if (status && !status->empty()) {
            predicates.emplace_back(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"enrollment_status">(), "node"), Op::equal, ruvia::db_expr::value(*status)));
        }
        if (groupId && !groupId->empty()) {
            if (*groupId == "ungrouped") {
                predicates.emplace_back(
                    ruvia::db_expr::unary(Unary::is_null, ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"group_id">(), "node"))
                );
            } else {
                const auto groups = selectedGroupIds(query, *groupId);
                predicates.emplace_back(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"group_id">(), "node"), Op::in, ruvia::db_expr::subquery(groups)));
            }
        }
        if (predicates.empty()) {
            return;
        }
        auto combined = predicates.front();
        for (std::size_t index = 1; index < predicates.size(); ++index) {
            combined = ruvia::db_expr::binary(combined, Op::and_, predicates[index]);
        }
        target.where(ruvia::db_predicate(ruvia::db_expr(combined).owned()));
    }

    template <typename Context>
    static ruvia::task<void> validateGroupParent(Context& c, std::string_view parentId, std::string_view groupId) {
        if (parentId.empty()) {
            co_return;
        }
        if (parentId == groupId) {
            service::common::fail(17003, "上级分组不能是自身", 409);
        }
        ruvia::db_query parent;
        auto parentBuilder = c.db().template repository<entities::EdgeNodeGroupEntity>().query_builder();
        parentBuilder.select({ { "value0", ruvia::db_expr(ruvia::db_expr::value(1)).cast(Type::integer) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()), Op::equal, ruvia::db_expr(ruvia::db_expr::value(parentId)).cast(Type::uuid))).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(Unary::is_null, ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()))).owned())).limit(1);
        const auto parentRows = co_await parentBuilder.get_raw_many();
        if (parentRows.empty()) {
            service::common::fail(17001, "上级分组不存在", 404);
        }
        if (!groupId.empty()) {
            ruvia::db_query roots;
            roots.select(ruvia::db_expr(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">(), "root")))
                .from(entities::EdgeNodeGroupEntity::table_name(), "root")
                .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"parent_id">(), "root"), Op::equal, ruvia::db_expr(ruvia::db_expr::value(groupId)).cast(Type::uuid))).owned()))
                .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(Unary::is_null, ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">(), "root"))).owned()));
            ruvia::db_query descendants;
            descendants.select(ruvia::db_expr(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">(), "child")))
                .from(entities::EdgeNodeGroupEntity::table_name(), "child")
                .join(ruvia::db_join_type::inner, "descendants", ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"parent_id">(), "child"), Op::equal, ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">(), "parent")), "parent")
                .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(Unary::is_null, ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">(), "child"))).owned()));
            roots.combine(ruvia::db_set_operation::union_all, descendants);
            ruvia::db_query cycle;
            auto cycleBuilder = c.db().template repository<entities::EdgeNodeGroupEntity>().query_builder("descendants");
            cycleBuilder.with("descendants", roots, { .recursive_ = true }).select({ { "value0", ruvia::db_expr(ruvia::db_expr::value(1)).cast(Type::integer) } }).from_cte("descendants").where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()), Op::equal, ruvia::db_expr(ruvia::db_expr::value(parentId)).cast(Type::uuid))).owned())).limit(1);
            const auto cycleRows = co_await cycleBuilder.get_raw_many();
            if (!cycleRows.empty()) {
                service::common::fail(17003, "不能把分组移动到自己的子分组", 409);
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
        ruvia::db_query query;
        const auto nodeId = ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">(), "node");
        const auto status = ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"status">(), "node");
        const auto capability = ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"capability">(), "node");
        const auto mobile = ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"mobile">(), "node");
        const auto config = db::jsonValue(query, status, "config");
        const auto outbox = db::jsonValue(query, status, "outbox");
        const auto signal = db::jsonValue(query, mobile, "signal");
        const auto vpnCapability = db::jsonValue(query, capability, "vpn");
        const auto tcpTraffic = db::jsonValue(query, status, "tcpTraffic");
        const auto vpnTraffic = db::jsonValue(query, status, "vpnTraffic");

        ruvia::db_query latest;
        const auto taskResult = ruvia::db_expr::column(entities::EdgeTaskEntity::column_name<"result">(), "task");
        auto latestBuilder = database.template repository<entities::EdgeTaskEntity>().query_builder("task");
        latestBuilder.select({ { entities::EdgeTaskEntity::column_name<"status">(), ruvia::db_expr::column(entities::EdgeTaskEntity::column_name<"status">(), "task") }, { kProgressPercentColumn, db::jsonText(latest, taskResult, "progressPercent") }, { kDownloadedBytesColumn, db::jsonText(latest, taskResult, "downloadedBytes") }, { kTotalBytesColumn, db::jsonText(latest, taskResult, "totalBytes") }, { kMessageColumn, db::jsonText(latest, taskResult, "message") } })
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeTaskEntity::column_name<"node_id">(), "task"), Op::equal, nodeId)).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeTaskEntity::column_name<"task_type">(), "task"), Op::equal, ruvia::db_expr(ruvia::db_expr::value("firmware")).cast(Type::text))).owned()))
            .order_by(ruvia::db_expr::column(entities::EdgeTaskEntity::column_name<"created_at">(), "task"), ruvia::order_direction::desc)
            .limit(1);

        ruvia::db_query vpn;
        const auto vpnNodeId = nodeId;
        const auto virtualCidr = ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"virtual_cidr">(), "route");
        const std::array<ruvia::db_order_term, 1> vpnOrder{ { { virtualCidr, ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };
        vpn.select(ruvia::db_expr(ruvia::db_expr::aggregate("string_agg", { virtualCidr, ruvia::db_expr(ruvia::db_expr::value(",")).cast(Type::text) }, false, vpnOrder)))
            .from(service::vpn::entities::VpnRouteEntity::table_name(), "route")
            .join(ruvia::db_join_type::inner, service::vpn::entities::VpnPeerEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">(), "peer"), Op::equal, ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"edge_peer_id">(), "route")), "peer")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">(), "peer"), Op::equal, vpnNodeId)).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">(), "peer"), Op::equal, ruvia::db_expr::value("active"))).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(Unary::is_true, ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"enabled">(), "route"))).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"status">(), "route"), Op::equal, ruvia::db_expr::value("active"))).owned()));

        const auto nodeColumn = [&query](std::string_view name) {
            return ruvia::db_expr::column(name, "node");
        };
        const auto firmwareColumn = [&query](std::string_view name) {
            return ruvia::db_expr::column(name, "firmware");
        };
        auto queryBuilder = database.template repository<entities::EdgeNodeEntity>().query_builder("node");
        queryBuilder.select({ { "value0", ruvia::db_expr(nodeId).cast(Type::text) }, { "imei", nodeColumn(entities::EdgeNodeEntity::column_name<"imei">()) }, { "name", textDefault(query, nodeColumn(entities::EdgeNodeEntity::column_name<"name">())) }, { "model", nodeColumn(entities::EdgeNodeEntity::column_name<"model">()) }, { "software_version", nodeColumn(entities::EdgeNodeEntity::column_name<"software_version">()) }, { "hostname", nodeColumn(entities::EdgeNodeEntity::column_name<"hostname">()) }, { "architecture", nodeColumn(entities::EdgeNodeEntity::column_name<"architecture">()) }, { "openwrt_release", nodeColumn(entities::EdgeNodeEntity::column_name<"openwrt_release">()) }, { "enrollment_status", nodeColumn(entities::EdgeNodeEntity::column_name<"enrollment_status">()) }, { "last_seen_at", textDefault(query, ruvia::db_expr::call("iot_utc_timestamp", { nodeColumn(entities::EdgeNodeEntity::column_name<"last_seen_at">()) })) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { nodeColumn(entities::EdgeNodeEntity::column_name<"created_at">()) }) }, { "value11", safeBigInt(query, db::jsonText(query, config, "activeVersion"), 0) }, { "value12", safeBigInt(query, db::jsonText(query, config, "desiredVersion"), 0) }, { "value13", textDefault(query, db::jsonText(query, config, "state"), "idle") }, { "value14", textDefault(query, db::jsonText(query, config, "message")) }, { "value15", safeBigInt(query, db::jsonText(query, outbox, "records"), 0) }, { "value16", safeBigInt(query, db::jsonText(query, outbox, "bytes"), 0) }, { "value17", textDefault(query, db::jsonText(query, db::jsonValue(query, status, "log"), "level"), "info") }, { "value18", booleanText(query, db::jsonText(query, capability, "networkConfig")) }, { "value19", safeBigInt(query, db::jsonText(query, capability, "networkConfigVersion"), 0) }, { "value20", booleanText(query, db::jsonText(query, capability, "firmwareUpdate")) }, { "value21", booleanText(query, db::jsonText(query, capability, "deviceConfig")) }, { "value22", booleanText(query, db::jsonText(query, capability, "modemControl")) }, { "value23", booleanText(query, db::jsonText(query, capability, "terminal")) }, { "value24", booleanText(query, db::jsonText(query, capability, "logs")) }, { "value25", booleanText(query, db::jsonText(query, mobile, "available")) }, { "value26", textDefault(query, db::jsonText(query, mobile, "simState"), "unknown") }, { "value27", textDefault(query, db::jsonText(query, mobile, "iccid")) }, { "value28", safeBigInt(query, db::jsonText(query, signal, "csq"), 99) }, { "value29", safeBigInt(query, db::jsonText(query, signal, "rssiDbm"), -1) }, { "value30", safeBigInt(query, db::jsonText(query, signal, "percent"), 0) }, { "value31", booleanText(query, db::jsonText(query, mobile, "registered")) }, { "value32", safeBigInt(query, db::jsonText(query, mobile, "registrationStatus"), -1) }, { "value33", textDefault(query, db::jsonText(query, mobile, "apn")) }, { "value34", textDefault(query, db::jsonText(query, mobile, "operator")) }, { "value35", booleanText(query, db::jsonText(query, mobile, "connected")) }, { "value36", textDefault(query, db::jsonText(query, mobile, "ipv4")) }, { "status", textDefault(query, firmwareColumn(entities::EdgeTaskEntity::column_name<"status">())) }, { "value38", safeBigInt(query, firmwareColumn(kProgressPercentColumn), 0) }, { "value39", safeBigInt(query, firmwareColumn(kDownloadedBytesColumn), 0) }, { "value40", safeBigInt(query, firmwareColumn(kTotalBytesColumn), 0) }, { "value41", textDefault(query, firmwareColumn(kMessageColumn)) }, { "value42", booleanText(query, db::jsonText(query, vpnCapability, "supportsVpn")) }, { "value43", textDefault(query, db::jsonText(query, vpnCapability, "wireguardVersion")) }, { "value44", textDefault(query, db::jsonText(query, vpnCapability, "agentVersion")) }, { "value45", textDefault(query, db::jsonText(query, vpnCapability, "publicKey")) }, { "group_id", textDefault(query, ruvia::db_expr(nodeColumn(entities::EdgeNodeEntity::column_name<"group_id">())).cast(Type::text)) }, { "value47", textDefault(query, ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"name">(), "group_item")) }, { "value48", textDefault(query, ruvia::db_expr::subquery(vpn)) }, { "value49", booleanText(query, db::jsonText(query, capability, "serialDebug")) }, { "value50", db::jsonText(query, tcpTraffic, "uploadBytes") }, { "value51", db::jsonText(query, tcpTraffic, "downloadBytes") }, { "value52", db::jsonText(query, tcpTraffic, "intervalMs") }, { "value53", db::jsonText(query, tcpTraffic, "sampleId") }, { "value54", db::jsonText(query, tcpTraffic, "month") }, { "value55", db::jsonText(query, tcpTraffic, "monthlyUploadBytes") }, { "value56", db::jsonText(query, tcpTraffic, "monthlyDownloadBytes") }, { "value57", db::jsonText(query, tcpTraffic, "day") }, { "value58", db::jsonText(query, tcpTraffic, "dailyUploadBytes") }, { "value59", db::jsonText(query, tcpTraffic, "dailyDownloadBytes") }, { "value60", db::jsonText(query, vpnTraffic, "uploadBytes") }, { "value61", db::jsonText(query, vpnTraffic, "downloadBytes") }, { "value62", db::jsonText(query, vpnTraffic, "intervalMs") }, { "value63", db::jsonText(query, vpnTraffic, "sampleId") }, { "value64", db::jsonText(query, vpnTraffic, "month") }, { "value65", db::jsonText(query, vpnTraffic, "monthlyUploadBytes") }, { "value66", db::jsonText(query, vpnTraffic, "monthlyDownloadBytes") }, { "value67", db::jsonText(query, vpnTraffic, "day") }, { "value68", db::jsonText(query, vpnTraffic, "dailyUploadBytes") }, { "value69", db::jsonText(query, vpnTraffic, "dailyDownloadBytes") }, { "value70", db::jsonValue(query, capability, "externalIo") }, { "value71", booleanText(query, db::jsonText(query, capability, "nodeIoControl")) }, { "value72", db::jsonValue(query, capability, "protocols") }, { "value73", booleanText(query, db::jsonText(query, capability, "modbusGatewayConfig")) }, { "derived_output_types", booleanText(query, db::jsonText(query, capability, "derivedOutputTypes")) }, { "sort_order", nodeColumn(entities::EdgeNodeEntity::column_name<"sort_order">()) } }).template join<entities::EdgeNodeGroupEntity>(ruvia::db_join_type::left, "group_item", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(nodeColumn(entities::EdgeNodeEntity::column_name<"group_id">()), Op::equal, ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">(), "group_item"))).owned())).join(ruvia::db_join_type::left, latestBuilder, "firmware", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr(ruvia::db_expr::value(true)).cast(Type::boolean)).owned()), { .lateral_ = true });
        return queryBuilder;
    }

    static std::int64_t integer(std::string_view value) {
        std::int64_t result{};
        const auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), result);
        return error == std::errc{} && end == value.data() + value.size() ? result : 0;
    }

    template <typename Context, typename Row>
    static ruvia::task<void> fillNode(Context& c, EdgeNodeDto& node, const Row& row) {
        NodeStatusDto status{};
        ConfigStatusDto config{};
        config.template set<"activeVersion">(integer(row[11].value().value_or(std::string_view{})));
        config.template set<"desiredVersion">(integer(row[12].value().value_or(std::string_view{})));
        config.template set<"state">(row[13].value().value_or(std::string_view{}));
        config.template set<"message">(row[14].value().value_or(std::string_view{}));
        OutboxStatusDto outbox{};
        outbox.template set<"records">(integer(row[15].value().value_or(std::string_view{})));
        outbox.template set<"bytes">(integer(row[16].value().value_or(std::string_view{})));
        LogStatusDto log{};
        log.template set<"level">(row[17].value().value_or(std::string_view{}));
        const auto session = co_await c.redis().get(
            service::message::edge::sessionKey(row[0].value().value_or(std::string_view{}))
        );
        status.template set<"online">(row[8].value().value_or(std::string_view{}) == "approved" && session.has_value());
        status.template set<"lastSeenAt">(row[9].value().value_or(std::string_view{}));
        status.template set<"config">(std::move(config));
        status.template set<"outbox">(std::move(outbox));
        status.template set<"log">(std::move(log));
        if (row[50].value() || row[55].value() || row[56].value() || row[58].value() || row[59].value()) {
            TcpTrafficDto traffic{};
            if (row[50].value()) {
                traffic.template set<"uploadBytes">(*row[50].value());
            }
            if (row[51].value()) {
                traffic.template set<"downloadBytes">(*row[51].value());
            }
            if (row[52].value()) {
                traffic.template set<"intervalMs">(*row[52].value());
            }
            if (row[53].value()) {
                traffic.template set<"sampleId">(*row[53].value());
            }
            if (row[54].value()) {
                traffic.template set<"month">(*row[54].value());
            }
            if (row[55].value()) {
                traffic.template set<"monthlyUploadBytes">(*row[55].value());
            }
            if (row[56].value()) {
                traffic.template set<"monthlyDownloadBytes">(*row[56].value());
            }
            if (row[57].value()) {
                traffic.template set<"day">(*row[57].value());
            }
            if (row[58].value()) {
                traffic.template set<"dailyUploadBytes">(*row[58].value());
            }
            if (row[59].value()) {
                traffic.template set<"dailyDownloadBytes">(*row[59].value());
            }
            status.template set<"tcpTraffic">(std::move(traffic));
        }
        if (row[60].value() || row[65].value() || row[66].value() || row[68].value() || row[69].value()) {
            TcpTrafficDto vpn{};
            if (row[60].value()) {
                vpn.template set<"uploadBytes">(*row[60].value());
            }
            if (row[61].value()) {
                vpn.template set<"downloadBytes">(*row[61].value());
            }
            if (row[62].value()) {
                vpn.template set<"intervalMs">(*row[62].value());
            }
            if (row[63].value()) {
                vpn.template set<"sampleId">(*row[63].value());
            }
            if (row[64].value()) {
                vpn.template set<"month">(*row[64].value());
            }
            if (row[65].value()) {
                vpn.template set<"monthlyUploadBytes">(*row[65].value());
            }
            if (row[66].value()) {
                vpn.template set<"monthlyDownloadBytes">(*row[66].value());
            }
            if (row[67].value()) {
                vpn.template set<"day">(*row[67].value());
            }
            if (row[68].value()) {
                vpn.template set<"dailyUploadBytes">(*row[68].value());
            }
            if (row[69].value()) {
                vpn.template set<"dailyDownloadBytes">(*row[69].value());
            }
            status.template set<"vpnTraffic">(std::move(vpn));
        }

        CapabilityDto capability{};
        capability.template set<"networkConfig">(row[18].value().value_or(std::string_view{}) == "t");
        capability.template set<"networkConfigVersion">(
            integer(row[19].value().value_or(std::string_view{}))
        );
        capability.template set<"firmwareUpdate">(row[20].value().value_or(std::string_view{}) == "t");
        capability.template set<"deviceConfig">(row[21].value().value_or(std::string_view{}) == "t");
        capability.template set<"modemControl">(row[22].value().value_or(std::string_view{}) == "t");
        capability.template set<"terminal">(row[23].value().value_or(std::string_view{}) == "t");
        capability.template set<"logs">(row[24].value().value_or(std::string_view{}) == "t");
        capability.template set<"serialDebug">(row[49].value().value_or(std::string_view{}) == "t");
        VpnCapabilityDto vpn{};
        vpn.template set<"supportsVpn">(row[42].value().value_or(std::string_view{}) == "t");
        vpn.template set<"wireguardVersion">(row[43].value().value_or(std::string_view{}));
        vpn.template set<"agentVersion">(row[44].value().value_or(std::string_view{}));
        vpn.template set<"publicKey">(row[45].value().value_or(std::string_view{}));
        capability.template set<"vpn">(std::move(vpn));
        capability.template set<"externalIo">(std::move(ruvia::parse_json<ExternalIoCapabilityDto>(row[70].value().value_or("{}"))).take_value());
        capability.template set<"nodeIoControl">(row[71].value().value_or("") == "t");
        capability.template set<"protocols">(std::move(ruvia::parse_json<ruvia::array<ruvia::string>>(row[72].value().value_or("[]"))).take_value());
        capability.template set<"modbusGatewayConfig">(row[73].value().value_or("") == "t");
        capability.template set<"derivedOutputTypes">(row[74].value().value_or("") == "t");

        SignalDto signal{};
        signal.template set<"csq">(integer(row[28].value().value_or(std::string_view{})));
        signal.template set<"rssiDbm">(integer(row[29].value().value_or(std::string_view{})));
        signal.template set<"percent">(integer(row[30].value().value_or(std::string_view{})));
        MobileDto mobile{};
        mobile.template set<"available">(row[25].value().value_or(std::string_view{}) == "t");
        mobile.template set<"simState">(row[26].value().value_or(std::string_view{}));
        mobile.template set<"iccid">(row[27].value().value_or(std::string_view{}));
        mobile.template set<"signal">(std::move(signal));
        mobile.template set<"registered">(row[31].value().value_or(std::string_view{}) == "t");
        mobile.template set<"registrationStatus">(
            integer(row[32].value().value_or(std::string_view{}))
        );
        mobile.template set<"apn">(row[33].value().value_or(std::string_view{}));
        mobile.template set<"operatorName">(row[34].value().value_or(std::string_view{}));
        mobile.template set<"connected">(row[35].value().value_or(std::string_view{}) == "t");
        mobile.template set<"ipv4">(row[36].value().value_or(std::string_view{}));

        FirmwareStatusDto firmware{};
        firmware.template set<"state">(row[37].value().value_or(std::string_view{}));
        firmware.template set<"progressPercent">(
            integer(row[38].value().value_or(std::string_view{}))
        );
        firmware.template set<"downloadedBytes">(
            integer(row[39].value().value_or(std::string_view{}))
        );
        firmware.template set<"totalBytes">(integer(row[40].value().value_or(std::string_view{})));
        firmware.template set<"message">(row[41].value().value_or(std::string_view{}));

        node.template set<"id">(row[0].value().value_or(std::string_view{}));
        node.template set<"sortOrder">(row[75].template as<std::int64_t>().value_or(0));
        node.template set<"imei">(row[1].value().value_or(std::string_view{}));
        node.template set<"name">(row[2].value().value_or(std::string_view{}));
        node.template set<"groupId">(row[46].value().value_or(std::string_view{}));
        node.template set<"groupName">(row[47].value().value_or(std::string_view{}));
        node.template set<"model">(row[3].value().value_or(std::string_view{}));
        node.template set<"softwareVersion">(row[4].value().value_or(std::string_view{}));
        node.template set<"hostname">(row[5].value().value_or(std::string_view{}));
        node.template set<"architecture">(row[6].value().value_or(std::string_view{}));
        node.template set<"openwrtRelease">(row[7].value().value_or(std::string_view{}));
        node.template set<"enrollmentStatus">(row[8].value().value_or(std::string_view{}));
        node.template set<"status">(std::move(status));
        node.template set<"capability">(std::move(capability));
        node.template set<"mobile">(std::move(mobile));
        node.template set<"firmware">(std::move(firmware));
        ruvia::boxed_array<ruvia::string> virtualCidrs{};
        for (const auto& cidr : split(row[48].value().value_or(std::string_view{}))) {
            if (!cidr.empty()) {
                virtualCidrs.emplace_back(cidr);
            }
        }
        node.template set<"vpnVirtualCidrs">(std::move(virtualCidrs));
        node.template set<"createdAt">(row[10].value().value_or(std::string_view{}));
    }

    static std::vector<std::string> split(std::string_view value) {
        std::vector<std::string> result;
        while (!value.empty()) {
            const auto comma = value.find(',');
            result.emplace_back(value.substr(0, comma));
            if (comma == std::string_view::npos) {
                break;
            }
            value.remove_prefix(comma + 1);
        }
        return result;
    }

    template <typename Database>
    static auto taskSelect(Database&& database, std::string_view nodeId) {
        ruvia::db_query query;
        const auto result = ruvia::db_expr::column(entities::EdgeTaskEntity::column_name<"result">(), "task");
        auto queryBuilder = database.template repository<entities::EdgeTaskEntity>().query_builder("task");
        queryBuilder.select({ { "id", ruvia::db_expr(ruvia::db_expr::column(entities::EdgeTaskEntity::column_name<"id">(), "task")).cast(Type::text) }, { "task_type", ruvia::db_expr::column(entities::EdgeTaskEntity::column_name<"task_type">(), "task") }, { "status", ruvia::db_expr::column(entities::EdgeTaskEntity::column_name<"status">(), "task") }, { "value3", textDefault(query, db::jsonText(query, result, "message")) }, { "value4", safeBigInt(query, db::jsonText(query, result, "progressPercent"), 0) }, { "value5", safeBigInt(query, db::jsonText(query, result, "downloadedBytes"), 0) }, { "value6", safeBigInt(query, db::jsonText(query, result, "totalBytes"), 0) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(entities::EdgeTaskEntity::column_name<"created_at">(), "task") }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(entities::EdgeTaskEntity::column_name<"updated_at">(), "task") }) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeTaskEntity::column_name<"node_id">(), "task"), Op::equal, ruvia::db_expr(ruvia::db_expr::value(nodeId)).cast(Type::uuid))).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeTaskEntity::column_name<"task_type">(), "task"), Op::not_equal, ruvia::db_expr::value(service::message::edge::kIoTaskType))).owned())).order_by(ruvia::db_expr::column(entities::EdgeTaskEntity::column_name<"created_at">(), "task"), ruvia::order_direction::desc).limit(50);
        return queryBuilder;
    }

    template <typename Context>
    static ruvia::task<ruvia::boxed_array<InterfaceDto>> interfaces(Context& c, std::string_view id) {
        ruvia::db_query query;
        const auto name = ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"name">(), "iface");
        const auto displayName = ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"display_name">(), "iface");
        const auto mac = textDefault(query, ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"mac">(), "iface"));
        const auto up = ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"is_up">(), "iface");
        const auto bridge = ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"is_bridge">(), "iface");
        const auto ipv4 = textDefault(query, ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"ipv4">(), "iface"));
        const auto prefixLength = ruvia::db_expr::coalesce({ ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"prefix_length">(), "iface"), ruvia::db_expr(ruvia::db_expr::value(0)).cast(Type::integer) });
        const auto gateway = textDefault(query, ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"gateway">(), "iface"));
        const auto bridgePortsJson = ruvia::db_expr::coalesce({ ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"bridge_ports">(), "iface"), ruvia::db_expr(ruvia::db_expr::value("[]")).cast(Type::jsonb) });
        const auto bridgeValue = ruvia::db_expr::column(kBridgePortColumn, "bridge_value");
        const std::array<ruvia::db_order_term, 1> bridgeOrder{ { { bridgeValue, ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };
        const auto bridgePorts = ruvia::db_expr::coalesce({ ruvia::db_expr::aggregate("string_agg", { bridgeValue, ruvia::db_expr(ruvia::db_expr::value(",")).cast(Type::text) }, false, bridgeOrder), ruvia::db_expr(ruvia::db_expr::value("")).cast(Type::text) });
        auto queryBuilder = c.db().template repository<entities::EdgeNodeInterfaceEntity>().query_builder("iface");

        const std::array<ruvia::db_source_column, 1> sourceColumns4{ { { .name_ = kBridgePortColumn } } };
        queryBuilder.select({ { "value0", name }, { "value1", displayName }, { "value2", mac }, { "value3", up }, { "value4", bridge }, { "value5", ipv4 }, { "value6", prefixLength }, { "value7", gateway }, { "value8", bridgePorts } }).join_function(ruvia::db_join_type::left, ruvia::db_expr::call("jsonb_array_elements_text", { bridgePortsJson }), "bridge_value", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr(ruvia::db_expr::value(true)).cast(Type::boolean)).owned()), { .lateral_ = true, .columns_ = sourceColumns4 }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"node_id">(), "iface"), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id)).cast(Type::uuid))).owned())).group_by({ name, displayName, mac, up, bridge, ipv4, prefixLength, gateway }).order_by(name);
        const auto rows = co_await queryBuilder.get_raw_many();
        ruvia::boxed_array<InterfaceDto> result{};
        for (const auto& row : rows) {
            auto& item = result.emplace_back();
            ruvia::boxed_array<ruvia::string> ports{};
            for (const auto& port : split(row[8].value().value_or(std::string_view{}))) {
                if (!port.empty()) {
                    ports.emplace_back(port);
                }
            }
            item.template set<"name">(row[0].value().value_or(std::string_view{}))
                .template set<"displayName">(row[1].value().value_or(std::string_view{}))
                .template set<"mac">(row[2].value().value_or(std::string_view{}))
                .template set<"up">(row[3].value().value_or(std::string_view{}) == "t")
                .template set<"bridge">(row[4].value().value_or(std::string_view{}) == "t")
                .template set<"ipv4">(row[5].value().value_or(std::string_view{}))
                .template set<"prefixLength">(integer(row[6].value().value_or(std::string_view{})))
                .template set<"gateway">(row[7].value().value_or(std::string_view{}))
                .template set<"bridgePorts">(std::move(ports));
        }
        co_return result;
    }

    template <typename Context>
    static ruvia::task<ruvia::boxed_array<NetworkDto>> networks(Context& c, std::string_view id) {
        ruvia::db_query query;
        const auto name = ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"name">(), "network");
        const auto mode = ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"address_mode">(), "network");
        const auto device = ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"device">(), "network");
        const auto up = ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"is_up">(), "network");
        const auto bridge = ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"is_bridge">(), "network");
        const auto ipv4 = textDefault(query, ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"ipv4">(), "network"));
        const auto prefixLength = ruvia::db_expr::coalesce({ ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"prefix_length">(), "network"), ruvia::db_expr(ruvia::db_expr::value(0)).cast(Type::integer) });
        const auto gateway = textDefault(query, ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"gateway">(), "network"));
        const auto bridgePortsJson = ruvia::db_expr::coalesce({ ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"bridge_ports">(), "network"), ruvia::db_expr(ruvia::db_expr::value("[]")).cast(Type::jsonb) });
        const auto bridgeValue = ruvia::db_expr::column(kBridgePortColumn, "bridge_value");
        const std::array<ruvia::db_order_term, 1> bridgeOrder{ { { bridgeValue, ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };
        const auto bridgePorts = ruvia::db_expr::coalesce({ ruvia::db_expr::aggregate("string_agg", { bridgeValue, ruvia::db_expr(ruvia::db_expr::value(",")).cast(Type::text) }, false, bridgeOrder), ruvia::db_expr(ruvia::db_expr::value("")).cast(Type::text) });
        auto queryBuilder = c.db().template repository<entities::EdgeNodeNetworkEntity>().query_builder("network");

        const std::array<ruvia::db_source_column, 1> sourceColumns5{ { { .name_ = kBridgePortColumn } } };
        queryBuilder.select({ { "value0", name }, { "value1", mode }, { "value2", device }, { "value3", up }, { "value4", bridge }, { "value5", ipv4 }, { "value6", prefixLength }, { "value7", gateway }, { "value8", bridgePorts } }).join_function(ruvia::db_join_type::left, ruvia::db_expr::call("jsonb_array_elements_text", { bridgePortsJson }), "bridge_value", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr(ruvia::db_expr::value(true)).cast(Type::boolean)).owned()), { .lateral_ = true, .columns_ = sourceColumns5 }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"node_id">(), "network"), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id)).cast(Type::uuid))).owned())).group_by({ name, mode, device, up, bridge, ipv4, prefixLength, gateway }).order_by(name);
        const auto rows = co_await queryBuilder.get_raw_many();
        ruvia::boxed_array<NetworkDto> result{};
        for (const auto& row : rows) {
            auto& item = result.emplace_back();
            ruvia::boxed_array<ruvia::string> ports{};
            for (const auto& port : split(row[8].value().value_or(std::string_view{}))) {
                if (!port.empty()) {
                    ports.emplace_back(port);
                }
            }
            item.template set<"name">(row[0].value().value_or(std::string_view{}))
                .template set<"mode">(row[1].value().value_or(std::string_view{}))
                .template set<"device">(row[2].value().value_or(std::string_view{}))
                .template set<"up">(row[3].value().value_or(std::string_view{}) == "t")
                .template set<"bridge">(row[4].value().value_or(std::string_view{}) == "t")
                .template set<"ipv4">(row[5].value().value_or(std::string_view{}))
                .template set<"prefixLength">(integer(row[6].value().value_or(std::string_view{})))
                .template set<"gateway">(row[7].value().value_or(std::string_view{}))
                .template set<"bridgePorts">(std::move(ports));
        }
        co_return result;
    }

    template <typename Context>
    static ruvia::task<ruvia::boxed_array<SerialDto>> serialPorts(Context& c, std::string_view id) {
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<entities::EdgeNodeSerialEntity>().query_builder();
        queryBuilder.select({ { "path", ruvia::db_expr::column(entities::EdgeNodeSerialEntity::column_name<"path">()) }, { "display_name", ruvia::db_expr::column(entities::EdgeNodeSerialEntity::column_name<"display_name">()) }, { "available", ruvia::db_expr::column(entities::EdgeNodeSerialEntity::column_name<"available">()) }, { "rs485", ruvia::db_expr::column(entities::EdgeNodeSerialEntity::column_name<"rs485">()) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeSerialEntity::column_name<"node_id">()), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id)).cast(Type::uuid))).owned())).order_by(ruvia::db_expr::column(entities::EdgeNodeSerialEntity::column_name<"path">()));
        const auto rows = co_await queryBuilder.get_raw_many();
        ruvia::boxed_array<SerialDto> result{};
        for (const auto& row : rows) {
            auto& item = result.emplace_back();
            item.template set<"path">(row[0].value().value_or(std::string_view{}))
                .template set<"displayName">(row[1].value().value_or(std::string_view{}))
                .template set<"available">(row[2].value().value_or(std::string_view{}) == "t")
                .template set<"rs485">(row[3].value().value_or(std::string_view{}) == "t");
        }
        co_return result;
    }

    template <typename Context>
    static ruvia::task<ruvia::boxed_array<TaskDto>> tasks(Context& c, std::string_view id) {
        const auto rows = co_await taskSelect(c.db(), id).get_raw_many();
        ruvia::boxed_array<TaskDto> result{};
        for (const auto& row : rows) {
            auto& item = result.emplace_back();
            item.template set<"id">(row[0].value().value_or(std::string_view{}))
                .template set<"taskType">(row[1].value().value_or(std::string_view{}))
                .template set<"status">(row[2].value().value_or(std::string_view{}))
                .template set<"message">(row[3].value().value_or(std::string_view{}))
                .template set<"progressPercent">(integer(row[4].value().value_or(std::string_view{})))
                .template set<"downloadedBytes">(integer(row[5].value().value_or(std::string_view{})))
                .template set<"totalBytes">(integer(row[6].value().value_or(std::string_view{})))
                .template set<"createdAt">(row[7].value().value_or(std::string_view{}))
                .template set<"updatedAt">(row[8].value().value_or(std::string_view{}));
        }
        co_return result;
    }

    static bool ipv4(std::string_view input, std::uint32_t& output) {
        output = 0;
        for (int part = 0; part < 4; ++part) {
            const auto dot = input.find('.');
            const auto token = input.substr(0, dot);
            unsigned value{};
            const auto [end, error] =
                std::from_chars(token.data(), token.data() + token.size(), value);
            if (token.empty() || error != std::errc{} || end != token.data() + token.size() ||
                value > 255 || (token.size() > 1 && token.front() == '0')) {
                return false;
            }
            output = (output << 8U) | value;
            if (part == 3) {
                return dot == std::string_view::npos;
            }
            if (dot == std::string_view::npos) {
                return false;
            }
            input.remove_prefix(dot + 1);
        }
        return false;
    }

    static void validateStaticNetwork(std::string_view ipText, std::uint32_t prefix, std::string_view gatewayText) {
        std::uint32_t address{};
        if (!ipv4(ipText, address) || prefix == 0 || prefix > 30) {
            service::common::fail(17003, "静态 IPv4 地址或前缀长度无效", 400);
        }
        const auto mask = 0xffffffffU << (32U - prefix);
        const auto host = address & ~mask;
        if (host == 0 || host == ~mask) {
            service::common::fail(17003, "静态 IPv4 不能是网络地址或广播地址", 400);
        }
        if (!gatewayText.empty()) {
            std::uint32_t gateway{};
            if (!ipv4(gatewayText, gateway) || (gateway & mask) != (address & mask) ||
                gateway == address || (gateway & ~mask) == 0 || (gateway & ~mask) == ~mask) {
                service::common::fail(17003, "网关必须是同网段内不同的合法主机地址", 400);
            }
        }
    }

    template <typename Context>
    static ruvia::task<std::unordered_set<std::string>>
    manageableInterfaces(Context& c, std::string_view nodeId) {
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<entities::EdgeNodeInterfaceEntity>().query_builder();
        queryBuilder.select({ { "name", ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"name">()) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"node_id">()), Op::equal, ruvia::db_expr(ruvia::db_expr::value(nodeId)).cast(Type::uuid))).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"name">()), Op::not_equal, ruvia::db_expr(ruvia::db_expr::value("lo")).cast(Type::text))).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(Unary::is_false, ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"is_bridge">()))).owned()));
        const auto rows = co_await queryBuilder.get_raw_many();
        std::unordered_set<std::string> result;
        for (const auto& row : rows) {
            result.emplace(row[0].value().value_or(std::string_view{}));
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
        std::string_view nodeId
    ) {
        ruvia::db_query query;
        const auto capability = ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"capability">());
        auto queryBuilder = c.db().template repository<entities::EdgeNodeEntity>().query_builder();
        queryBuilder.select({ { "enrollment_status", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"enrollment_status">()) }, { "value1", booleanText(query, db::jsonText(query, capability, "networkConfig")) }, { "value2", safeBigInt(query, db::jsonText(query, capability, "networkConfigVersion"), 0) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()), Op::equal, ruvia::db_expr(ruvia::db_expr::value(nodeId)).cast(Type::uuid))).owned())).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        if (rows.front()[0].value().value_or(std::string_view{}) != "approved") {
            service::common::fail(17002, "边缘节点尚未批准注册", 409);
        }
        if (rows.front()[1].value().value_or(std::string_view{}) != "t") {
            service::common::fail(17004, "网络配置不可用", 409);
        }
        const auto version = rows.front()[2].template as<std::int64_t>().value_or(0);
        if (version < 3) {
            service::common::fail(17004, "节点代理版本过旧，请先升级后再管理网络", 409);
        }
        co_return version;
    }

    static bool hex(std::string_view value, std::uint8_t* output, std::size_t size) {
        if (value.size() != size * 2) {
            return false;
        }
        for (std::size_t index = 0; index < size; ++index) {
            const int high = service::common::hexDigit(value[index * 2]);
            const int low = service::common::hexDigit(value[index * 2 + 1]);
            if (high < 0 || low < 0) {
                return false;
            }
            output[index] = static_cast<std::uint8_t>((high << 4U) | low);
        }
        return true;
    }

    template <typename Context>
    static ruvia::task<void> requireNodeCapability(Context& c, std::string_view nodeId, std::string_view key, std::string_view feature) {
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<entities::EdgeNodeEntity>().query_builder();
        queryBuilder.select({ { "enrollment_status", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"enrollment_status">()) }, { "capability", booleanText(query, db::jsonText(query, ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"capability">()), key)) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()), Op::equal, ruvia::db_expr(ruvia::db_expr::value(nodeId)).cast(Type::uuid))).owned())).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        if (rows.front()[0].value().value_or(std::string_view{}) != "approved") {
            service::common::fail(17002, "边缘节点尚未批准注册", 409);
        }
        if (!rows.front()[1].template as<bool>().value_or(false)) {
            service::common::fail(17004, std::string(feature) + "不可用", 409);
        }
    }

    template <typename Context, typename Request>
    static ruvia::task<void>
    createNetworkTaskAndQueue(Context& c, std::string_view nodeId, std::string_view taskId, std::size_t interfaceCount, const Request& request) {
        ruvia::db_query query;
        const auto requestJson = ruvia::db_expr::call("jsonb_build_object", { ruvia::db_expr(ruvia::db_expr::value("interfaceCount")).cast(Type::text), ruvia::db_expr(ruvia::db_expr::value(static_cast<std::int64_t>(interfaceCount))).cast(Type::big_int) });
        const std::array<std::string_view, 5> queryColumns{ entities::EdgeTaskEntity::column_name<"id">(), entities::EdgeTaskEntity::column_name<"node_id">(), entities::EdgeTaskEntity::column_name<"task_type">(), entities::EdgeTaskEntity::column_name<"request">(), entities::EdgeTaskEntity::column_name<"created_by">() };
        auto queryBuilder = c.db().template repository<entities::EdgeTaskEntity>().insert_builder();
        ruvia::db_values_builder queryValues(queryColumns);
        queryValues.row({ ruvia::db_expr(ruvia::db_expr::value(taskId)).cast(Type::uuid), ruvia::db_expr(ruvia::db_expr::value(nodeId)).cast(Type::uuid), ruvia::db_expr::value("network"), requestJson, ruvia::db_expr(ruvia::db_expr::value(c.userId)).cast(Type::uuid) });
        queryBuilder.insert_from(queryColumns, queryValues.query());
        (void)co_await queryBuilder.execute();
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
    DebugConnection(ruvia::context& context, const debug::EventRegistry<debug::EventContext>& registry)
        : context_(context), socket_(context.websocket()), tasks_(context.worker()), stop_({ context.stop_token(), tasks_.token() }),
          registry_(registry),
          identity_{ service::utils::nextUuid(context.worker_state<service::common::UuidV7State>()) } {}

    ruvia::task<void> run() {
        // Authorization loss fails closed; every connection owns its receiver.
        auto authorization = context_.redis().with_options({ .stop_token_ = stop_.token() }).subscription();
        const auto authTopic = service::message::live::channel(context_.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, service::message::live::topic::kAuth);
        co_await debug::confirmSubscription(authorization, authTopic);
        tasks_.spawn(watchResourceAuthorization(authorization));
        tasks_.spawn(watchTokenExpiry());
        bool malformed = false;
        try {
            while (auto frame = co_await socket_.read()) {
                if (!frame->text()) {
                    malformed = true;
                    break;
                }
                co_await accept(debug::Request::parse(frame->payload()));
            }
        } catch (const std::exception& error) {
            LOG_DEBUG << "edge debug connection closed after invalid frame: " << error.what();
            malformed = true;
        }
        closing_ = true;
        for (auto& [id, operation] : operations_) {
            operation->stop.request_stop();
        }
        tasks_.request_stop();
        try {
            co_await socket_.close({ .code_ = malformed ? ruvia::websocket_close_code(1002) : ruvia::websocket_close_status::normal_closure, .reason_ = "debug session ended" });
        } catch (const std::exception& error) {
            LOG_DEBUG << "edge debug connection close handshake failed: " << error.what();
        }
        try {
            co_await tasks_.join();
        } catch (const std::exception& error) {
            LOG_WARN << "edge debug connection task failed: " << error.what();
        }
        operations_.clear();
        co_await closeResources({});
        identity_.accessToken.clear();
    }

  private:
    ruvia::task<void> reply(std::string_view id, std::string_view data, bool error = false) {
        if (closing_) {
            co_return;
        }
        const auto wire = "{\"id\":" + service::utils::jsonQuoted(id) +
            (error ? ",\"error\":" : ",\"data\":") + std::string(data) + "}";
        co_await socket_.text(wire);
    }

    ruvia::task<void> reject(std::string_view id, std::int64_t code, std::string_view message) {
        const auto data = "{\"code\":" + std::to_string(code) + ",\"message\":" + service::utils::jsonQuoted(message) + "}";
        co_await reply(id, data, true);
    }

    ruvia::task<void> accept(debug::Request request) {
        if (seen_.size() >= 100000) {
            co_await reject(request.id, 10002, "当前会话请求数量已达上限，请重新连接");
            co_return;
        }
        if (!seen_.insert(request.id).second) {
            co_await reject(request.id, 10002, "每次请求必须使用新的 UUID");
            co_return;
        }
        if (request.event == "subscription.cancel") {
            const auto data = std::move(ruvia::json_value::parse(request.data)).take_value();
            const auto target = data.get<ruvia::string>("subscriptionId").value();
            if (!target || !service::common::isUuid(target->view())) {
                co_await reject(request.id, 10001, "订阅编号无效");
                co_return;
            }
            const auto found = operations_.find(std::string(target->view()));
            if (found != operations_.end()) {
                const auto operation = found->second;
                if (!operation->request.event.ends_with(".subscribe")) {
                    co_await reject(request.id, 10001, "只能取消订阅");
                    co_return;
                }
                operation->stop.request_stop();
                // Acknowledge only after the subscription has released its
                // notification receiver and finished any in-flight response.
                (void)co_await operation->completion.second.receive({ .stop_token_ = tasks_.token() });
            }
            co_await reply(request.id, "null");
            co_return;
        }
        if (operations_.size() >= 128) {
            co_await reject(request.id, 10002, "并发请求过多");
            co_return;
        }
        auto operation = std::make_shared<debug::Operation>(context_.worker());
        operation->request = std::move(request);
        operations_.emplace(operation->request.id, operation);
        tasks_.spawn(execute(std::move(operation)));
    }

    ruvia::task<void> execute(std::shared_ptr<debug::Operation> operation) {
        // Handle options replace, not accumulate, tokens: keep the connection's
        // cancellation on every handle this operation derives from context_.
        const ruvia::stop_group operationStop({ operation->stop.token(), context_.stop_token() });
        auto stop = operationStop.token();
        // Groups outlive every subscription, event context and wait using their
        // token; a subscription keeps the lifetime its first result returned.
        std::optional<ruvia::stop_group> resourceStop;
        std::optional<ruvia::stop_group> resultStop;
        ruvia::stop_token resultLifetime;
        const auto& request = operation->request;
        const bool subscription = request.event.ends_with(".subscribe");
        std::int64_t code = 0;
        std::string message;
        std::string previous;
        bool first = true;
        try {
            if (subscription) {
                (void)registry_.policy(request.event);
                if (identity_.accessToken.empty()) {
                    throw debug::EventError(11004, "未登录");
                }
                const auto document = std::move(ruvia::json_value::parse(request.data)).take_value();
                const auto body = document.get<TerminalSessionInput>();
                if (body) {
                    const auto prefix = request.event == "edge.terminal.events.subscribe" ? "terminal:" : "serial:";
                    const auto found = resources_.find(prefix + std::string(body->get<"sessionId">().view()));
                    if (found != resources_.end()) {
                        resourceStop.emplace(std::initializer_list<ruvia::stop_token>{ stop, found->second->lifetime.token() });
                        stop = resourceStop->token();
                    }
                }
            }
            bool reconnect = false;
            do {
                reconnect = false;
                auto notification = context_.redis().with_options({ .stop_token_ = stop }).subscription();
                const auto topic = subscription ? subscriptionTopic(request) : std::string{};
                if (subscription) {
                    co_await debug::confirmSubscription(notification, topic);
                }
                do {
                    const auto revision = identity_.revision;
                    debug::EventContext event(context_, identity_, request, stop, resources_, operation->state);
                    const auto policy = registry_.policy(request.event);
                    if (policy.authenticated) {
                        if (identity_.accessToken.empty()) {
                            throw debug::EventError(11004, "未登录");
                        }
                        const auto principal = service::middleware::authPort(event).verifyAccessToken(context_, identity_.accessToken);
                        if (principal.state != service::middleware::AccessTokenState::valid) {
                            const bool expired = principal.state == service::middleware::AccessTokenState::expired;
                            throw debug::EventError(expired ? 11005 : 11006, expired ? "登录已过期" : "登录令牌无效");
                        }
                        event.userId = principal.userId;
                        if (!policy.permission.empty()) {
                            co_await service::middleware::authPort(event).requirePermission(event, event.userId, policy.permission);
                        }
                        if (stop.stop_requested() || identity_.revision != revision) {
                            break;
                        }
                    }
                    const auto result = co_await registry_.invoke(event);
                    if (!resultStop) {
                        resultLifetime = result.lifetime;
                        resultStop.emplace(std::initializer_list<ruvia::stop_token>{ operationStop.token(), resultLifetime });
                    } else if (result.lifetime != resultLifetime) {
                        throw std::logic_error("edge debug subscription lifetime changed");
                    }
                    stop = resultStop->token();
                    if (stop.stop_requested()) {
                        break;
                    }
                    if (identity_.revision != revision) {
                        if (!result.identityChanged) {
                            break;
                        }
                        // A successful identity change invalidates all earlier work.
                        for (auto& [id, pending] : operations_) {
                            if (id != request.id) {
                                pending->stop.request_stop();
                            }
                        }
                        std::string owner;
                        if (!identity_.accessToken.empty()) {
                            auto principal = service::middleware::authPort(event).verifyAccessToken(context_, identity_.accessToken);
                            if (principal.state != service::middleware::AccessTokenState::valid) {
                                const bool expired = principal.state == service::middleware::AccessTokenState::expired;
                                throw debug::EventError(expired ? 11005 : 11006, expired ? "登录已过期" : "登录令牌无效");
                            }
                            owner = std::move(principal.userId);
                        }
                        co_await closeResources(owner);
                    }
                    if (first || result.incremental || previous != result.data) {
                        co_await reply(request.id, result.data);
                    }
                    first = false;
                    previous = result.data;
                    if (!subscription || result.topic.empty()) {
                        break;
                    }
                    if (result.topic != topic) {
                        throw std::logic_error("edge debug subscription topic changed");
                    }
                    if (result.more) {
                        continue;
                    }
                    try {
                        co_await awaitTopic(notification, result.topic, stop);
                    } catch (const ruvia::redis_error& error) {
                        if (error.code() != ruvia::backend_error_code::io_error) {
                            throw;
                        }
                        LOG_DEBUG << "edge debug subscription reconnecting: " << error.what();
                        reconnect = true;
                        break;
                    }
                } while (!stop.stop_requested());
            } while (reconnect && !stop.stop_requested());
        } catch (const debug::EventError& error) {
            code = error.code;
            message = error.what();
        } catch (const std::invalid_argument&) {
            code = 10001;
            message = "事件参数校验失败";
        } catch (const ruvia::http_error& error) {
            const auto info = error.info();
            code = service::common::errorCode(info.code(), info.status().value());
            message = info.message();
        } catch (const std::exception& error) {
            LOG_WARN << "edge debug event " << request.event << " failed: " << error.what();
            code = 10004;
            message = "操作失败";
        }
        if (code && !stop.stop_requested() && !closing_) {
            try {
                co_await reject(request.id, code, message);
            } catch (const std::exception& error) {
                LOG_DEBUG << "edge debug rejection was not delivered: " << error.what();
            }
        }
        operations_.erase(request.id);
        operation->completion.first.close();
    }

    static std::string subscriptionTopic(const debug::Request& request) {
        if (request.event != "edge.terminal.events.subscribe" && request.event != "edge.serial.events.subscribe") {
            throw debug::EventError(10003, "未知调试订阅");
        }
        const auto document = std::move(ruvia::json_value::parse(request.data)).take_value();
        const auto body = document.get<TerminalSessionInput>();
        if (!body || !service::common::isUuid(body->get<"id">().view()) || !service::common::isUuid(body->get<"sessionId">().view())) {
            throw debug::EventError(10001, "调试订阅参数无效");
        }
        const auto node = body->get<"id">().view(), id = body->get<"sessionId">().view();
        if (request.event == "edge.terminal.events.subscribe") {
            return service::message::terminal::terminalEventTopic(node, id);
        }
        if (request.event == "edge.serial.events.subscribe") {
            return service::message::serial_debug::eventTopic(node, id);
        }
        throw debug::EventError(10003, "未知调试订阅");
    }

    ruvia::task<void> awaitTopic(ruvia::redis_subscription& notification, std::string_view topic, ruvia::stop_token stop) {
        while (!stop.stop_requested()) {
            const auto event = co_await notification.read();
            if (!event) {
                if (stop.stop_requested()) {
                    co_return;
                }
                throw ruvia::redis_error(ruvia::backend_error_code::io_error, "edge debug subscription ended");
            }
            if (const auto* message = event->message(); message && message->channel() == topic) {
                co_return;
            }
        }
    }

    ruvia::task<void> closeResources(std::string_view retainedOwner) {
        std::vector<std::pair<std::string, std::shared_ptr<debug::ConnectionResource>>> closing;
        for (const auto& [id, resource] : resources_) {
            if (resource->owner != retainedOwner || resource->lifetime.stop_requested()) {
                resource->lifetime.request_stop();
                closing.emplace_back(id, resource);
            }
        }
        for (const auto& [id, resource] : closing) {
            const debug::Request request;
            std::any state;
            debug::EventContext event(context_, identity_, request, {}, resources_, state);
            event.userId = resource->owner;
            try {
                co_await resource->close(event);
                resources_.erase(id);
            } catch (const std::exception& error) {
                // Retain the stopped identity for a later cleanup attempt.
                // Collector leases also bound resources after process failure.
                LOG_WARN << "edge debug resource " << id << " close failed: " << error.what();
            }
        }
    }

    ruvia::task<void> watchResourceAuthorization(ruvia::redis_subscription& notification) {
        const auto stop = tasks_.token();
        try {
            while (!stop.stop_requested()) {
                const auto wake = co_await notification.read();
                if (!wake || stop.stop_requested()) {
                    break;
                }
                if (!wake->message()) {
                    continue;
                }
                if (resources_.empty()) {
                    continue;
                }
                const auto revision = identity_.revision;
                const debug::Request request;
                std::any state;
                debug::EventContext event(context_, identity_, request, stop_.token(), resources_, state);
                bool denied = false;
                try {
                    auto principal = service::middleware::authPort(event).verifyAccessToken(context_, identity_.accessToken);
                    if (principal.state != service::middleware::AccessTokenState::valid) {
                        const bool expired = principal.state == service::middleware::AccessTokenState::expired;
                        throw debug::EventError(expired ? 11005 : 11006, expired ? "登录已过期" : "登录令牌无效");
                    }
                    event.userId = std::move(principal.userId);
                    std::unordered_set<std::string> permissions;
                    for (const auto& [id, resource] : resources_) {
                        permissions.insert(resource->permission);
                    }
                    for (const auto& permission : permissions) {
                        co_await service::middleware::authPort(event).requirePermission(event, event.userId, permission);
                        if (identity_.revision != revision || stop.stop_requested()) {
                            break;
                        }
                    }
                } catch (const std::exception& error) {
                    LOG_DEBUG << "edge debug authorization rejected: " << error.what();
                    // Fail closed: an expired token, revoked permission or failed
                    // check releases every resource of the connection.
                    denied = true;
                }
                if (denied && identity_.revision == revision) {
                    co_await closeResources({});
                } else if (identity_.revision == revision) {
                    co_await closeResources(event.userId);
                }
            }
        } catch (const std::exception& error) {
            LOG_WARN << "edge debug authorization subscription failed: " << error.what();
        }
        if (!stop.stop_requested()) {
            co_await closeResources({});
            co_await socket_.close({ .code_ = ruvia::websocket_close_status::internal_error, .reason_ = "authorization subscription ended" });
        }
    }

    ruvia::task<void> watchTokenExpiry() {
        const auto stop = tasks_.token();
        while (co_await ruvia::sleep_for(context_.worker(), std::chrono::seconds(15), stop) == ruvia::timer_sleep_result::elapsed) {
            if (identity_.accessToken.empty()) {
                continue;
            }
            bool expired = false;
            try {
                expired = service::middleware::authPort(context_).verifyAccessToken(context_, identity_.accessToken).state != service::middleware::AccessTokenState::valid;
            } catch (const std::exception& error) {
                LOG_DEBUG << "edge debug authorization expired: " << error.what();
                expired = true;
            }
            if (expired) {
                co_await closeResources({});
            }
        }
    }

    ruvia::context& context_;
    ruvia::websocket& socket_;
    ruvia::task_scope tasks_;
    // Connection and task cancellation for handles derived from context_.
    const ruvia::stop_group stop_;
    const debug::EventRegistry<debug::EventContext>& registry_;
    debug::ConnectionResources resources_;
    debug::SessionIdentity identity_;
    std::unordered_map<std::string, std::shared_ptr<debug::Operation>> operations_;
    std::unordered_set<std::string> seen_;
    bool closing_{};
};

} // namespace service::edge_node
