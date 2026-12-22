#include "service/modules/edge_node/edge_node.service.h"

#include <algorithm>
#include <array>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <edge.pb.h>
#include <exception>
#include <filesystem>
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
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "service/common/device.entity.h"
#include "service/common/vpn.entity.h"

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
#include <ruvia/db_executor.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/decimal_text.h>
#include <ruvia/operation_options.h>

#include "service/common/advisory_lock.h"
#include "service/common/database.h"
#include "service/common/feature_ports.h"
#include "service/common/message_edge.h"
#include "service/common/message_envelope.h"
#include "service/common/message_vpn.h"
#include "service/common/timestamp.h"
#include "service/middleware/auth.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/modules/vpn/vpn.service.h"
#include "service/utils/base64.h"
#include "service/utils/json.h"

namespace service::edge_node {

namespace module_pb = ::iot::edge::v1;
namespace sql = service::common::database;

// ===== FirmwareUpload PIMPL locks & implementation =====

struct FirmwareUpload::StagedFileLock::Impl final {
#ifdef _WIN32
    HANDLE handle{ INVALID_HANDLE_VALUE };
    OVERLAPPED overlap{};
#else
    int descriptor{ -1 };
#endif
};

FirmwareUpload::StagedFileLock::StagedFileLock(const std::filesystem::path& path, bool create)
    : path_(path), created_(create), impl_(std::make_unique<Impl>()) {
#ifdef _WIN32
    impl_->handle = CreateFileW(path.c_str(), GENERIC_READ | GENERIC_WRITE, FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr, create ? CREATE_NEW : OPEN_EXISTING, FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
    if (impl_->handle == INVALID_HANDLE_VALUE) {
        const auto error = GetLastError();
        if (!create && (error == ERROR_FILE_NOT_FOUND || error == ERROR_SHARING_VIOLATION || error == ERROR_ACCESS_DENIED)) {
            return;
        }
        throw std::system_error(error, std::system_category(), "open staged upload");
    }
    BY_HANDLE_FILE_INFORMATION info{};
    if (!GetFileInformationByHandle(impl_->handle, &info) || (info.dwFileAttributes & (FILE_ATTRIBUTE_REPARSE_POINT | FILE_ATTRIBUTE_DIRECTORY))) {
        CloseHandle(impl_->handle);
        impl_->handle = INVALID_HANDLE_VALUE;
        return;
    }
    // Reserve a byte beyond all supported upload sizes; regular writes use another handle.
    impl_->overlap.Offset = 0xfffffffe;
    impl_->overlap.OffsetHigh = 0xffffffff;
    locked_ = LockFileEx(impl_->handle, LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &impl_->overlap) != 0;
#else
    impl_->descriptor = ::open(path.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW | (create ? O_CREAT | O_EXCL : 0), 0600);
    if (impl_->descriptor < 0) {
        if (!create && (errno == ENOENT || errno == ELOOP)) {
            return;
        }
        throw std::system_error(errno, std::generic_category(), "open staged upload");
    }
    struct stat status{};
    locked_ = ::fstat(impl_->descriptor, &status) == 0 && S_ISREG(status.st_mode) && ::flock(impl_->descriptor, LOCK_EX | LOCK_NB) == 0;
#endif
    if (create && !locked_) {
        release();
        std::error_code ignored;
        std::filesystem::remove(path_, ignored);
        throw std::runtime_error("Cannot lock staged upload");
    }
}

FirmwareUpload::StagedFileLock::~StagedFileLock() {
    if (created_ && locked_) {
        std::error_code ignored;
        std::filesystem::remove(path_, ignored);
    }
    release();
}

void FirmwareUpload::StagedFileLock::release() noexcept {
    if (!impl_) {
        locked_ = false;
        return;
    }
#ifdef _WIN32
    if (impl_->handle != INVALID_HANDLE_VALUE) {
        CloseHandle(impl_->handle);
        impl_->handle = INVALID_HANDLE_VALUE;
    }
#else
    if (impl_->descriptor >= 0) {
        ::close(impl_->descriptor);
        impl_->descriptor = -1;
    }
#endif
    locked_ = false;
}

struct FirmwareUpload::DirectoryLock::Impl final {
#ifdef _WIN32
    HANDLE handle{ INVALID_HANDLE_VALUE };
#else
    int descriptor{ -1 };
#endif
};

FirmwareUpload::DirectoryLock::DirectoryLock(const std::filesystem::path& directory, Mode mode)
    : impl_(std::make_unique<Impl>()) {
    const auto path = directory / ".upload-recovery.lock";
#ifdef _WIN32
    impl_->handle = CreateFileW(path.c_str(), GENERIC_READ | GENERIC_WRITE, FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr, OPEN_ALWAYS, FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
    if (impl_->handle == INVALID_HANDLE_VALUE) {
        throw std::system_error(GetLastError(), std::system_category(), "open upload directory lock");
    }
    BY_HANDLE_FILE_INFORMATION info{};
    if (!GetFileInformationByHandle(impl_->handle, &info) || (info.dwFileAttributes & (FILE_ATTRIBUTE_REPARSE_POINT | FILE_ATTRIBUTE_DIRECTORY))) {
        release();
        throw std::runtime_error("Upload directory lock is not a regular file");
    }
    OVERLAPPED overlap{};
    const DWORD flags = mode == Mode::ExclusiveTry ? LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY : 0;
    if (LockFileEx(impl_->handle, flags, 0, 1, 0, &overlap)) {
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
    impl_->descriptor = ::open(path.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW | O_CREAT, 0600);
    if (impl_->descriptor < 0) {
        throw std::system_error(errno, std::generic_category(), "open upload directory lock");
    }
    struct stat status{};
    if (::fstat(impl_->descriptor, &status) != 0 || !S_ISREG(status.st_mode)) {
        release();
        throw std::runtime_error("Upload directory lock is not a regular file");
    }
    const int operation = mode == Mode::ExclusiveTry ? LOCK_EX | LOCK_NB : LOCK_SH;
    int result{};
    do {
        result = ::flock(impl_->descriptor, operation);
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

FirmwareUpload::DirectoryLock::~DirectoryLock() {
    release();
}

void FirmwareUpload::DirectoryLock::release() noexcept {
    if (!impl_) {
        return;
    }
#ifdef _WIN32
    if (impl_->handle != INVALID_HANDLE_VALUE) {
        CloseHandle(impl_->handle);
        impl_->handle = INVALID_HANDLE_VALUE;
    }
#else
    if (impl_->descriptor >= 0) {
        ::close(impl_->descriptor);
        impl_->descriptor = -1;
    }
#endif
}

std::optional<std::size_t> FirmwareUpload::recoverAbandoned(const std::filesystem::path& directory) {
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
        if (path.extension() != ".upload" || !ruvia::uuid::try_parse(path.stem().string())) {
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

FirmwareUpload::FirmwareUpload(std::string id, std::filesystem::path directory, std::uint64_t size)
    : id(std::move(id)), path(std::move(directory) / (this->id + ".upload")), size(size) {
    if (size == 0 || size > kMaxBytes) {
        throw std::invalid_argument("Invalid upload size");
    }
    // 并发上传共享目录锁互不阻塞；恢复扫描持排他锁时等待其结束，而不是失败。
    DirectoryLock directoryClaim(path.parent_path(), DirectoryLock::Mode::SharedWait);
    fileLock_ = std::make_unique<StagedFileLock>(path, true);
    output_.open(path, std::ios::binary | std::ios::trunc);
    if (!output_) {
        throw std::runtime_error("Cannot create upload file");
    }
}

FirmwareUpload::~FirmwareUpload() {
    output_.close();
    std::error_code ignored;
    std::filesystem::remove(path, ignored);
}

void FirmwareUpload::appendBytes(std::string_view bytes) {
    if (finished_ || bytes.empty() || bytes.size() > kChunkBytes || bytes.size() > size - received) {
        throw std::invalid_argument("Upload exceeds declared size");
    }
    output_.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    if (!output_) {
        throw std::runtime_error("Cannot persist upload chunk");
    }
    try {
        digest_.update(bytes);
    } catch (const std::runtime_error&) {
        throw std::runtime_error("Cannot persist upload chunk");
    }
    received += bytes.size();
}

std::string FirmwareUpload::finish() {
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
    try {
        hash_ = ruvia::encode_lower_hex(digest_.finish());
    } catch (const std::runtime_error&) {
        throw std::runtime_error("Cannot finish upload digest");
    }
    finished_ = true;
    return hash_;
}

namespace {

using Type = ruvia::db_data_type;

constexpr std::int64_t kDhcpServerNetworkConfigVersion = 4;
// 最新固件任务横向子查询的派生列名（非实体列）。
constexpr std::string_view kProgressPercentColumn = "progress_percent";
constexpr std::string_view kDownloadedBytesColumn = "downloaded_bytes";
constexpr std::string_view kTotalBytesColumn = "total_bytes";
constexpr std::string_view kMessageColumn = "message";
// jsonb_array_elements_text 返回的派生列名（非实体列）。
constexpr std::string_view kBridgePortColumn = "value";

std::string binary(const std::uint8_t* data, std::size_t size) {
    return { reinterpret_cast<const char*>(data), size };
}

ruvia::db_expr textDefault(const ruvia::db_expr& value, std::string_view fallback = {}) {
    return ruvia::db_expr::coalesce({ value, ruvia::db_expr::value(fallback).cast(Type::text) });
}

ruvia::db_expr nullableText(std::string_view value) {
    return ruvia::db_expr::null_if(ruvia::db_expr::value(value).cast(Type::text), ruvia::db_expr::value("").cast(Type::text));
}

ruvia::db_expr booleanText(const ruvia::db_expr& value) {
    const auto normalized = ruvia::db_expr::call("lower", { textDefault(value) });
    const auto trueValue = ruvia::db_expr::value(true).cast(Type::boolean);
    const auto falseValue = ruvia::db_expr::value(false).cast(Type::boolean);
    return ruvia::db_expr::case_when({ { normalized == ruvia::db_expr::value("true").cast(Type::text), trueValue }, { normalized == ruvia::db_expr::value("t").cast(Type::text), trueValue }, { normalized == ruvia::db_expr::value("1").cast(Type::text), trueValue } }, falseValue);
}

ruvia::db_expr safeBigInt(const ruvia::db_expr& value, std::int64_t fallback) {
    const auto text = textDefault(value);
    const auto valid = ruvia::pg_expr::regex(text, "^-?[0-9]{1,18}$");
    return ruvia::db_expr::coalesce({ ruvia::db_expr::case_when({ { valid, ruvia::db_expr(text).cast(Type::big_int) } }), ruvia::db_expr::value(fallback).cast(Type::big_int) });
}

ruvia::db_query selectedGroupIds(std::string_view rootId) {
    ruvia::db_query roots;
    roots.select(entities::EdgeNodeGroupEntity::column<"id">("root").to_expr())
        .from(entities::EdgeNodeGroupEntity::table_name(), "root")
        .where(entities::EdgeNodeGroupEntity::column<"id">("root").to_expr() == ruvia::db_expr::value(rootId).cast(Type::uuid))
        .and_where(entities::EdgeNodeGroupEntity::column<"deleted_at">("root").is_null());

    ruvia::db_query descendants;
    descendants.select(entities::EdgeNodeGroupEntity::column<"id">("child").to_expr())
        .from(entities::EdgeNodeGroupEntity::table_name(), "child")
        .join(ruvia::db_join_type::inner, "selected_group", "parent", entities::EdgeNodeGroupEntity::column<"parent_id">("child") == entities::EdgeNodeGroupEntity::column<"id">("parent"))
        .and_where(entities::EdgeNodeGroupEntity::column<"deleted_at">("child").is_null());
    roots.combine(ruvia::db_set_operation::union_all, descendants);

    ruvia::db_query result;
    result.with("selected_group", roots, { .recursive_ = true })
        .select(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()))
        .from("selected_group");
    return result;
}

std::vector<std::string_view> split(std::string_view value) {
    std::vector<std::string_view> result;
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

bool ipv4(std::string_view input, std::uint32_t& output) {
    output = 0;
    for (int part = 0; part < 4; ++part) {
        const auto dot = input.find('.');
        const auto token = input.substr(0, dot);
        const auto value = ruvia::parse_integer<unsigned>(token);
        if (!value || *value > 255 || (token.size() > 1 && token.front() == '0')) {
            return false;
        }
        output = (output << 8U) | *value;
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

void validateStaticNetwork(std::string_view ipText, std::uint32_t prefix, std::string_view gatewayText) {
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

const service::middleware::AuthPort& debugAuth(ruvia::upgraded_context& context) {
    const auto& auth = service::middleware::authPort(context);
    if (!auth.verifyUpgradedAccessToken || !auth.verifyUpgradedSession) {
        service::common::fail(service::common::kServerErrorCode, "认证能力未装配", 500);
    }
    return auth;
}

void requireDebugPrincipal(const service::middleware::AccessTokenCheck& principal) {
    using State = service::middleware::AccessTokenState;
    if (principal.state == State::expired || (principal.expiresAt && *principal.expiresAt <= std::chrono::system_clock::now())) {
        throw debug::EventError(11005, "登录已过期");
    }
    if (principal.state != State::valid) {
        throw debug::EventError(11006, "登录令牌无效");
    }
}

ruvia::task<service::middleware::AccessTokenCheck> debugPrincipal(ruvia::upgraded_context& context, service::middleware::AccessTokenCheck principal) {
    requireDebugPrincipal(principal);
    co_await debugAuth(context).verifyUpgradedSession(context, principal);
    co_return principal;
}

ruvia::task<void> applyEdgeNodeScope(service::middleware::RequestContext& c, ruvia::db_query_builder<entities::EdgeNodeEntity>& builder) {
    if (c.userId.empty()) {
        co_return;
    }
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (actor.superadmin) {
        co_return;
    }
    const auto pendingMatch = entities::EdgeNodeEntity::column<"enrollment_status">("node").to_expr() == "pending";
    const auto approverMatch = entities::EdgeNodeEntity::column<"approved_by">("node").to_expr() == ruvia::db_expr::value(actor.userId).cast(Type::uuid);
    const auto grantMatch = ruvia::db_expr::binary(entities::EdgeNodeEntity::column<"id">("node").to_expr().cast(Type::text), ruvia::db_binary_operator::in, ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(actor, "edge_node", "read")))
                                .is_true();
    builder.and_where((pendingMatch || approverMatch) || grantMatch);
}

ruvia::task<void> requireNodeAccess(service::middleware::RequestContext& c, std::string_view nodeId, std::string_view requiredAction) {
    if (!ruvia::uuid::try_parse(nodeId)) {
        service::common::fail(kNotFoundErrorCode, "边缘节点不存在", 404);
    }
    if (c.userId.empty()) {
        co_return;
    }
    auto nodeBuilder = db(c).repository<entities::EdgeNodeEntity>().query_builder();
    nodeBuilder.select({
                           entities::EdgeNodeEntity::column<"enrollment_status">().select(),
                           { "approved_by", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"approved_by">()).cast(Type::text) },
                       })
        .where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid));
    const auto node = co_await nodeBuilder.get_first();
    if (!node) {
        service::common::fail(kNotFoundErrorCode, "边缘节点不存在", 404);
    }
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (actor.superadmin) {
        co_return;
    }
    const auto status = node->get<"enrollment_status">();
    const auto approvedBy = node->is_null<"approved_by">() ? std::string_view{} : std::string_view(node->get<"approved_by">());
    if ((requiredAction == "read" && status == "pending") ||
        (!approvedBy.empty() && approvedBy == actor.userId) ||
        co_await service::auth::ResourceAcl::hasAccess(c, actor, "edge_node", nodeId, requiredAction)) {
        co_return;
    }
    service::common::fail(kPermissionDeniedErrorCode, "没有边缘节点操作权限", 403);
}

ruvia::task<void> requireNodeCapability(service::middleware::RequestContext& c, std::string_view nodeId, std::string_view key, std::string_view feature) {
    auto queryBuilder = db(c).repository<entities::EdgeNodeEntity>().query_builder();
    queryBuilder.select({ entities::EdgeNodeEntity::column<"enrollment_status">().select(), { "capability", booleanText(ruvia::pg_expr::json_get_text(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"capability">()), key)) } }).where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid));
    const auto node = co_await queryBuilder.get_first<entities::NodeCapability>();
    if (!node) {
        service::common::fail(17001, "边缘节点不存在", 404);
    }
    if (node->get<"enrollment_status">() != "approved") {
        service::common::fail(17002, "边缘节点尚未批准注册", 409);
    }
    if (!node->get<"capability">()) {
        service::common::fail(17004, std::string(feature) + "不可用", 409);
    }
}

ruvia::task<void> scheduleFirmwareCleanup(service::middleware::RequestContext& c, std::string_view stage) {
    try {
        co_await service::common::requirePort<service::common::EdgeControlPort>(c, "Edge control port is not registered")
            .scheduleFirmwareCleanup(service::common::connectionContext(c));
    } catch (const std::exception& error) {
        // 回收由下一次固件事件或进程重启时重算；调度失败不改变已完成的业务结果。
        LOG_WARN << "edge firmware cleanup schedule failed: stage=" << stage << " error=" << error.what();
    }
}

template <typename Request>
ruvia::task<void> queueControl(service::middleware::RequestContext& context, std::string_view nodeId, service::message::edge::NodeOperation operation, const Request& request) {
    std::string requestPayload;
    if (!request.SerializeToString(&requestPayload)) {
        service::common::fail(17010, "边缘命令编码失败", 500);
    }
    co_await service::common::requirePort<service::common::EdgeControlPort>(context, "Edge control port is not registered")
        .executeNodeOperation(service::common::connectionContext(context), operation, nodeId, requestPayload);
}

// Confirm the reply watcher on this Worker's LiveHub before sending the request.
// Lost notifications are recovered from the persisted result, never by
// issuing the control request twice.
template <typename Request>
ruvia::task<std::optional<entities::NodeResultRecord>> requestNodeResult(service::middleware::RequestContext& c, std::string_view nodeId, service::message::edge::NodeOperation operation, const Request& request, const std::string& key) {
    const auto hub = c.worker_state<std::shared_ptr<service::common::LivePort>>();
    if (!hub) {
        throw std::runtime_error("edge node result watcher requires the Worker live port");
    }
    const ruvia::operation_deadline deadline{ std::chrono::seconds(10) };
    service::utils::WorkerWake wake(c.worker());
    service::utils::WorkerWake confirmWake(c.worker());
    const auto watcher = hub->watch(
        std::vector<std::string>{ key },
        [&wake](std::string_view, std::string_view) {
            wake.notify();
        },
        [&wake, &confirmWake](bool) {
            confirmWake.notify();
            wake.notify();
        }
    );
    bool requested = false;
    std::optional<entities::NodeResultRecord> result;
    while (!c.stop_token().stop_requested() && !deadline.expired()) {
        while (!watcher->confirmed() && !c.stop_token().stop_requested() && !deadline.expired()) {
            const auto status = co_await confirmWake.wait({ .timeout_ = deadline.timeout(), .stop_token_ = c.stop_token() });
            if (status != ruvia::wait_status::value) {
                break;
            }
        }
        if (!watcher->confirmed() || deadline.expired() || c.stop_token().stop_requested()) {
            break;
        }
        if (!requested) {
            co_await queueControl(c, nodeId, operation, request);
            requested = true;
        }
        while (!c.stop_token().stop_requested() && !deadline.expired() && watcher->confirmed()) {
            bool transientError = false;
            try {
                if (auto payload = co_await redis(c).get(key)) {
                    result.emplace(entities::NodeResultRecord{ std::move(*payload) });
                    break;
                }
            } catch (const ruvia::redis_error& error) {
                if (error.code() != ruvia::backend_error_code::io_error &&
                    error.code() != ruvia::backend_error_code::timeout) {
                    throw;
                }
                LOG_DEBUG << "edge node result read interrupted: " << error.what();
                transientError = true;
            }
            if (transientError) {
                (void)co_await ruvia::sleep_for(c.worker(), std::chrono::milliseconds(50), c.stop_token());
                continue;
            }
            const auto status = co_await wake.wait({ .timeout_ = deadline.timeout(), .stop_token_ = c.stop_token() });
            if (status != ruvia::wait_status::value) {
                break;
            }
        }
        if (result) {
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

ruvia::task<module_pb::ModbusGatewayResult> requestGateway(service::middleware::RequestContext& c, std::string_view nodeId, module_pb::ModbusGatewayRequest request) {
    const auto capability = ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"capability">());
    auto node = db(c).repository<entities::EdgeNodeEntity>().query_builder();
    node.select({ entities::EdgeNodeEntity::column<"enrollment_status">().select(), { "gateway", booleanText(ruvia::pg_expr::json_get_text(capability, "modbusGateway")) }, { "config", booleanText(ruvia::pg_expr::json_get_text(capability, "modbusGatewayConfig")) } })
        .where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid));
    const auto capabilities = co_await node.get_first<entities::GatewayCapability>();
    if (!capabilities) {
        service::common::fail(17001, "边缘节点不存在", 404);
    }
    if (capabilities->get<"enrollment_status">() != "approved") {
        service::common::fail(17002, "边缘节点尚未批准注册", 409);
    }
    if (!capabilities->get<"gateway">()) {
        service::common::fail(17004, "Modbus 网关远程配置（请升级节点固件）不可用", 409);
    }
    const bool configSupported = capabilities->get<"config">();
    if (request.has_settings()) {
        if (!configSupported) {
            service::common::fail(17004, "Modbus 网关逻辑接口与从站 ID 配置（请升级节点固件）不可用", 409);
        }
        auto network = db(c).repository<entities::EdgeNodeNetworkEntity>().query_builder();
        network.where(ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid))
            .and_where(ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"name">()) == ruvia::db_expr::value(std::string_view(request.settings().interface_name())).cast(Type::text));
        if (!co_await network.get_exists()) {
            service::common::fail(17003, "监听接口必须是节点已存在的 OpenWrt 逻辑接口", 400);
        }
    }
    if (!co_await redis(c).get(service::message::edge::sessionKey(nodeId))) {
        service::common::fail(17019, "节点当前离线", 409);
    }
    const auto requestId = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
    std::uint8_t bytes[16]{};
    if (!service::common::uuidBytes(requestId, bytes)) {
        service::common::fail(17025, "网关请求 ID 无效", 500);
    }
    request.set_request_id(binary(bytes, sizeof(bytes)));
    const auto payload = co_await requestNodeResult(c, nodeId, service::message::edge::NodeOperation::ModbusGateway, request, service::message::edge::modbusGatewayResultKey(c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, nodeId, requestId));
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

template <typename Database>
ruvia::task<IoStateDto> loadIoState(Database& database, std::string_view nodeId, const std::optional<std::string>& session, const std::optional<std::string>& storedJson) {
    using Node = entities::EdgeNodeEntity;
    using Binding = service::common::entities::ExternalIoBindingEntity;
    using Device = service::common::entities::DeviceEntity;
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
    const CapabilityDto capability = std::move(ruvia::parse_json<CapabilityDto>(node->template get<"capability">())).value();
    const std::optional<State> stored = storedJson ? std::optional(std::move(ruvia::parse_json<State>(std::string_view(*storedJson))).value()) : std::nullopt;
    const bool ioSupported = capability.get<"externalIo">() && capability.get<"externalIo">()->get<"supported">().value_or(false);
    const bool current = ioSupported && session && stored && stored->get<"session">().view() == std::string_view(*session);
    service::message::edge::IoSnapshot snapshot{};
    if (stored) {
        snapshot = std::move(ruvia::parse_json<service::message::edge::IoSnapshot>(stored->get<"snapshot">().view())).value();
    }
    std::map<std::string, std::vector<IoBindingDto>, std::less<>> bindings;
    auto bindingQuery = database.template repository<Binding>().query_builder("b");
    bindingQuery.select({ Binding::column<"channel">("b").select(), { "device", sql::text(Binding::column<"device_id">("b").to_expr()) }, Device::column<"name">("d").select(), { "point", sql::text(Binding::column<"point_id">("b").to_expr()) } })
        .template join<Device>(ruvia::db_join_type::inner, "d", Device::column<"id">("d") == Binding::column<"device_id">("b"))
        .where(Binding::column<"node_id">("b").to_expr() == ruvia::db_expr::value(nodeId).cast(Type::uuid))
        .and_where(Device::column<"deleted_at">("d").to_expr().is_null());
    const ruvia::entity_rows<entities::IoBindingDetails> bindingRows = co_await bindingQuery.template get_many<entities::IoBindingDetails>();
    for (const auto& row : bindingRows) {
        IoBindingDto binding{};
        binding.set<"deviceId">(row.get<"device">());
        binding.set<"deviceName">(row.get<"name">());
        binding.set<"pointId">(row.get<"point">());
        bindings[row.get<"channel">()].push_back(std::move(binding));
    }
    ruvia::db_query documents;
    documents.select({ Task::column<"id">().select(), Task::column<"status">().select(), ruvia::db_expr(ruvia::pg_expr::json_get_text(Task::column<"request">().to_expr(), "channel")).as("channel"), ruvia::db_expr(ruvia::pg_expr::json_get_text(Task::column<"result">().to_expr(), "message")).as("message"), ruvia::db_expr(ruvia::pg_expr::json_get_text(Task::column<"result">().to_expr(), "writeAckMissing")).as("uncertain"), Task::column<"updated_at">().select(), ruvia::db_expr((Task::column<"status">() != std::string_view("succeeded") && Task::column<"status">() != std::string_view("failed"))).as("active") })
        .from(Task::table_name())
        .where(Task::column<"node_id">() == nodeId && Task::column<"task_type">() == service::message::edge::kIoTaskType);
    auto recent = database.template repository<Task>().query_builder("task");
    const auto taskChannel = ruvia::db_expr::table_column("task", "channel");
    recent.with("documents", documents).from_cte("documents").select({ { "id", ruvia::db_expr::table_column("task", "id").cast(Type::text) }, { "status", ruvia::db_expr::table_column("task", "status") }, { "channel", taskChannel }, { "message", ruvia::db_expr::table_column("task", "message") }, { "uncertain", ruvia::db_expr::table_column("task", "uncertain") } });
    ruvia::pg_query_builder(recent).distinct_on({ taskChannel });
    recent.order_by(taskChannel)
        .add_order_by(ruvia::db_expr::table_column("task", "active"), ruvia::order_direction::desc)
        .add_order_by(ruvia::db_expr::table_column("task", "updated_at"), ruvia::order_direction::desc)
        .add_order_by(ruvia::db_expr::table_column("task", "id"), ruvia::order_direction::desc);
    const ruvia::entity_rows<entities::IoTaskDetails> tasks = co_await recent.template get_many<entities::IoTaskDetails>();
    ruvia::model_array<IoChannelDto> rows{};
    const ruvia::model_array<ExternalIoChannelDto> emptyChannels{};
    const auto advertisedChannels = capability.get<"externalIo">() ? &capability.get<"externalIo">()->get<"channels">() : nullptr;
    for (const auto& channel : advertisedChannels && *advertisedChannels ? **advertisedChannels : emptyChannels) {
        const auto name = channel.get<"channel">()->view();
        service::message::edge::IoChannelState value{};
        value.set<"channel">(name).set<"kind">(channel.get<"kind">()->view()).set<"available">(channel.get<"available">().value_or(false)).set<"controllable">(channel.get<"controllable">().value_or(false));
        if (stored) {
            for (const auto& item : snapshot.get<"channels">()) {
                if (item.get<"channel">().view() == name && item.get<"kind">().view() == channel.get<"kind">()->view()) {
                    value.set<"available">(channel.get<"available">().value_or(false) && item.get<"available">()).set<"controllable">(channel.get<"controllable">().value_or(false) && item.get<"controllable">());
                    if (item.get<"value">()) {
                        value.set<"value">(item.get<"value">()->view());
                    }
                    break;
                }
            }
        }
        ruvia::model_array<IoBindingDto> assigned{};
        if (const auto found = bindings.find(name); found != bindings.end()) {
            for (auto& binding : found->second) {
                assigned.push_back(std::move(binding));
            }
        }
        auto& row = rows.emplace_back();
        row.set<"state">(std::move(value)).set<"bindings">(std::move(assigned));
        for (const auto& task : tasks) {
            const auto channelId = task.is_null<"channel">() ? std::string_view{} : std::string_view(task.get<"channel">());
            if (channelId != name) {
                continue;
            }
            const auto& status = task.get<"status">();
            TaskDto taskDto{};
            taskDto.set<"id">(task.get<"id">());
            taskDto.set<"taskType">(service::message::edge::kIoTaskType);
            taskDto.set<"status">(status);
            taskDto.set<"message">(task.is_null<"message">() ? std::string_view{} : std::string_view(task.get<"message">()));
            taskDto.set<"uncertain">(!task.is_null<"uncertain">() && task.get<"uncertain">() == "true");
            if (status != "succeeded" && status != "failed") {
                row.set<"pending">(taskDto);
            }
            row.set<"lastControl">(std::move(taskDto));
            break;
        }
    }
    IoStateDto result{};
    result.set<"online">(session.has_value()).set<"current">(current).set<"controlSupported">(ioSupported && capability.get<"nodeIoControl">().value_or(false)).set<"channels">(std::move(rows));
    if (stored) {
        result.set<"observedAtMs">(stored->get<"observed_at_ms">());
    }
    co_return result;
}

void applyNodeFilters(ruvia::db_query_builder<entities::EdgeNodeEntity>& target, std::optional<std::string_view> keyword, std::optional<std::string_view> status, std::optional<std::string_view> groupId) {
    if (keyword && !keyword->empty()) {
        const auto pattern = "%" + std::string(*keyword) + "%";
        const auto nodeImei = ruvia::pg_column<entities::EdgeNodeEntity, "imei">("node").ilike(pattern);
        const auto nodeName = ruvia::pg_expr::ilike(textDefault(entities::EdgeNodeEntity::column<"name">("node").to_expr()), pattern);
        const auto groupName = ruvia::pg_expr::ilike(textDefault(entities::EdgeNodeGroupEntity::column<"name">("group_item").to_expr()), pattern);
        const auto model = ruvia::pg_column<entities::EdgeNodeEntity, "model">("node").ilike(pattern);
        target.and_where(nodeImei || nodeName || groupName || model);
    }
    if (status && !status->empty()) {
        target.and_where(entities::EdgeNodeEntity::column<"enrollment_status">("node") == *status);
    }
    if (groupId && !groupId->empty()) {
        if (*groupId == "ungrouped") {
            target.and_where(entities::EdgeNodeEntity::column<"group_id">("node").is_null());
        } else {
            const auto groups = selectedGroupIds(*groupId);
            target.and_where(entities::EdgeNodeEntity::column<"group_id">("node").in(groups));
        }
    }
}

ruvia::task<void> validateGroupParent(service::middleware::RequestContext& c, std::string_view parentId, std::string_view groupId) {
    if (parentId.empty()) {
        co_return;
    }
    if (parentId == groupId) {
        service::common::fail(17006, "上级分组不能是自身", 409);
    }
    auto parentBuilder = db(c).repository<entities::EdgeNodeGroupEntity>().query_builder();
    parentBuilder.where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()) == ruvia::db_expr::value(parentId).cast(Type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null());
    if (!co_await parentBuilder.get_exists()) {
        service::common::fail(17001, "上级分组不存在", 404);
    }
    if (!groupId.empty()) {
        ruvia::db_query roots;
        roots.select(entities::EdgeNodeGroupEntity::column<"id">("root").to_expr())
            .from(entities::EdgeNodeGroupEntity::table_name(), "root")
            .where(entities::EdgeNodeGroupEntity::column<"parent_id">("root").to_expr() == ruvia::db_expr::value(groupId).cast(Type::uuid))
            .and_where(entities::EdgeNodeGroupEntity::column<"deleted_at">("root").is_null());
        ruvia::db_query descendants;
        descendants.select(entities::EdgeNodeGroupEntity::column<"id">("child").to_expr())
            .from(entities::EdgeNodeGroupEntity::table_name(), "child")
            .join(ruvia::db_join_type::inner, "descendants", "parent", entities::EdgeNodeGroupEntity::column<"parent_id">("child") == entities::EdgeNodeGroupEntity::column<"id">("parent"))
            .and_where(entities::EdgeNodeGroupEntity::column<"deleted_at">("child").is_null());
        roots.combine(ruvia::db_set_operation::union_all, descendants);
        auto cycleBuilder = db(c).repository<entities::EdgeNodeGroupEntity>().query_builder("descendants");
        cycleBuilder.with("descendants", roots, { .recursive_ = true }).select({ entities::EdgeNodeGroupEntity::column_name<"id">() }).from_cte("descendants").where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()) == ruvia::db_expr::value(parentId).cast(Type::uuid));
        if (co_await cycleBuilder.get_exists()) {
            service::common::fail(17006, "不能把分组移动到自己的子分组", 409);
        }
    }
}

auto nodeSelect(ruvia::db_executor database) {
    const auto nodeId = entities::EdgeNodeEntity::column<"id">("node").to_expr();
    const auto status = entities::EdgeNodeEntity::column<"status">("node").to_expr();
    const auto capability = entities::EdgeNodeEntity::column<"capability">("node").to_expr();
    const auto mobile = entities::EdgeNodeEntity::column<"mobile">("node").to_expr();
    const auto config = ruvia::pg_expr::json_get(status, "config");
    const auto outbox = ruvia::pg_expr::json_get(status, "outbox");
    const auto signal = ruvia::pg_expr::json_get(mobile, "signal");
    const auto vpnCapability = ruvia::pg_expr::json_get(capability, "vpn");
    const auto tcpTraffic = ruvia::pg_expr::json_get(status, "tcpTraffic");
    const auto vpnTraffic = ruvia::pg_expr::json_get(status, "vpnTraffic");

    const auto taskResult = entities::EdgeTaskEntity::column<"result">("task").to_expr();
    auto latestBuilder = database.repository<entities::EdgeTaskEntity>().query_builder("task");
    latestBuilder.select({ entities::EdgeTaskEntity::column<"status">("task").select(), { kProgressPercentColumn, ruvia::pg_expr::json_get_text(taskResult, "progressPercent") }, { kDownloadedBytesColumn, ruvia::pg_expr::json_get_text(taskResult, "downloadedBytes") }, { kTotalBytesColumn, ruvia::pg_expr::json_get_text(taskResult, "totalBytes") }, { kMessageColumn, ruvia::pg_expr::json_get_text(taskResult, "message") } })
        .where(entities::EdgeTaskEntity::column<"node_id">("task").to_expr() == nodeId)
        .and_where(entities::EdgeTaskEntity::column<"task_type">("task").to_expr() == ruvia::db_expr::value("firmware").cast(Type::text))
        .order_by(entities::EdgeTaskEntity::column<"created_at">("task").desc())
        .limit(1);

    ruvia::db_query vpn;
    const auto vpnNodeId = nodeId;
    const auto virtualCidr = service::common::entities::VpnRouteEntity::column<"virtual_cidr">("route").to_expr();
    const std::array<ruvia::db_order_term, 1> vpnOrder{ { { virtualCidr, ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };
    vpn.select(ruvia::pg_expr::ordered_aggregate("string_agg", { virtualCidr, ruvia::db_expr::value(",").cast(Type::text) }, vpnOrder))
        .from(service::common::entities::VpnRouteEntity::table_name(), "route")
        .join(ruvia::db_join_type::inner, service::common::entities::VpnPeerEntity::table_name(), "peer", service::common::entities::VpnPeerEntity::column<"id">("peer") == service::common::entities::VpnRouteEntity::column<"edge_peer_id">("route"))
        .where(service::common::entities::VpnPeerEntity::column<"edge_node_id">("peer").to_expr() == vpnNodeId)
        .and_where(service::common::entities::VpnPeerEntity::column<"status">("peer").to_expr() == "active")
        .and_where(service::common::entities::VpnRouteEntity::column<"enabled">("route").is_true())
        .and_where(service::common::entities::VpnRouteEntity::column<"status">("route").to_expr() == "active");

    const auto nodeColumn = [](std::string_view name) {
        return ruvia::db_expr::table_column("node", name);
    };
    const auto firmwareColumn = [](std::string_view name) {
        return ruvia::db_expr::table_column("firmware", name);
    };
    auto queryBuilder = database.repository<entities::EdgeNodeEntity>().query_builder("node");
    ruvia::pg_query_builder(queryBuilder.select({ { "value0", ruvia::db_expr(nodeId).cast(Type::text) }, { "imei", nodeColumn(entities::EdgeNodeEntity::column_name<"imei">()) }, { "name", textDefault(nodeColumn(entities::EdgeNodeEntity::column_name<"name">())) }, { "model", nodeColumn(entities::EdgeNodeEntity::column_name<"model">()) }, { "software_version", nodeColumn(entities::EdgeNodeEntity::column_name<"software_version">()) }, { "hostname", nodeColumn(entities::EdgeNodeEntity::column_name<"hostname">()) }, { "architecture", nodeColumn(entities::EdgeNodeEntity::column_name<"architecture">()) }, { "openwrt_release", nodeColumn(entities::EdgeNodeEntity::column_name<"openwrt_release">()) }, { "enrollment_status", nodeColumn(entities::EdgeNodeEntity::column_name<"enrollment_status">()) }, { "last_seen_at", textDefault(ruvia::db_expr::call("iot_utc_timestamp", { nodeColumn(entities::EdgeNodeEntity::column_name<"last_seen_at">()) })) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { nodeColumn(entities::EdgeNodeEntity::column_name<"created_at">()) }) }, { "value11", safeBigInt(ruvia::pg_expr::json_get_text(config, "activeVersion"), 0) }, { "value12", safeBigInt(ruvia::pg_expr::json_get_text(config, "desiredVersion"), 0) }, { "value13", textDefault(ruvia::pg_expr::json_get_text(config, "state"), "idle") }, { "value14", textDefault(ruvia::pg_expr::json_get_text(config, "message")) }, { "value15", safeBigInt(ruvia::pg_expr::json_get_text(outbox, "records"), 0) }, { "value16", safeBigInt(ruvia::pg_expr::json_get_text(outbox, "bytes"), 0) }, { "value17", textDefault(ruvia::pg_expr::json_path_text(status, { "log", "level" }), "info") }, { "value18", booleanText(ruvia::pg_expr::json_get_text(capability, "networkConfig")) }, { "value19", safeBigInt(ruvia::pg_expr::json_get_text(capability, "networkConfigVersion"), 0) }, { "value20", booleanText(ruvia::pg_expr::json_get_text(capability, "firmwareUpdate")) }, { "value21", booleanText(ruvia::pg_expr::json_get_text(capability, "deviceConfig")) }, { "value22", booleanText(ruvia::pg_expr::json_get_text(capability, "modemControl")) }, { "value23", booleanText(ruvia::pg_expr::json_get_text(capability, "terminal")) }, { "value24", booleanText(ruvia::pg_expr::json_get_text(capability, "logs")) }, { "value25", booleanText(ruvia::pg_expr::json_get_text(mobile, "available")) }, { "value26", textDefault(ruvia::pg_expr::json_get_text(mobile, "simState"), "unknown") }, { "value27", textDefault(ruvia::pg_expr::json_get_text(mobile, "iccid")) }, { "value28", safeBigInt(ruvia::pg_expr::json_get_text(signal, "csq"), 99) }, { "value29", safeBigInt(ruvia::pg_expr::json_get_text(signal, "rssiDbm"), -1) }, { "value30", safeBigInt(ruvia::pg_expr::json_get_text(signal, "percent"), 0) }, { "value31", booleanText(ruvia::pg_expr::json_get_text(mobile, "registered")) }, { "value32", safeBigInt(ruvia::pg_expr::json_get_text(mobile, "registrationStatus"), -1) }, { "value33", textDefault(ruvia::pg_expr::json_get_text(mobile, "apn")) }, { "value34", textDefault(ruvia::pg_expr::json_get_text(mobile, "operator")) }, { "value35", booleanText(ruvia::pg_expr::json_get_text(mobile, "connected")) }, { "value36", textDefault(ruvia::pg_expr::json_get_text(mobile, "ipv4")) }, { "status", textDefault(firmwareColumn(entities::EdgeTaskEntity::column_name<"status">())) }, { "value38", safeBigInt(firmwareColumn(kProgressPercentColumn), 0) }, { "value39", safeBigInt(firmwareColumn(kDownloadedBytesColumn), 0) }, { "value40", safeBigInt(firmwareColumn(kTotalBytesColumn), 0) }, { "value41", textDefault(firmwareColumn(kMessageColumn)) }, { "value42", booleanText(ruvia::pg_expr::json_get_text(vpnCapability, "supportsVpn")) }, { "value43", textDefault(ruvia::pg_expr::json_get_text(vpnCapability, "wireguardVersion")) }, { "value44", textDefault(ruvia::pg_expr::json_get_text(vpnCapability, "agentVersion")) }, { "value45", textDefault(ruvia::pg_expr::json_get_text(vpnCapability, "publicKey")) }, { "group_id", textDefault(ruvia::db_expr(nodeColumn(entities::EdgeNodeEntity::column_name<"group_id">())).cast(Type::text)) }, { "value47", textDefault(entities::EdgeNodeGroupEntity::column<"name">("group_item").to_expr()) }, { "value48", textDefault(ruvia::db_expr::subquery(vpn)) }, { "value49", booleanText(ruvia::pg_expr::json_get_text(capability, "serialDebug")) }, { "value50", ruvia::pg_expr::json_get_text(tcpTraffic, "uploadBytes") }, { "value51", ruvia::pg_expr::json_get_text(tcpTraffic, "downloadBytes") }, { "value52", ruvia::pg_expr::json_get_text(tcpTraffic, "intervalMs") }, { "value53", ruvia::pg_expr::json_get_text(tcpTraffic, "sampleId") }, { "value54", ruvia::pg_expr::json_get_text(tcpTraffic, "month") }, { "value55", ruvia::pg_expr::json_get_text(tcpTraffic, "monthlyUploadBytes") }, { "value56", ruvia::pg_expr::json_get_text(tcpTraffic, "monthlyDownloadBytes") }, { "value57", ruvia::pg_expr::json_get_text(tcpTraffic, "day") }, { "value58", ruvia::pg_expr::json_get_text(tcpTraffic, "dailyUploadBytes") }, { "value59", ruvia::pg_expr::json_get_text(tcpTraffic, "dailyDownloadBytes") }, { "value60", ruvia::pg_expr::json_get_text(vpnTraffic, "uploadBytes") }, { "value61", ruvia::pg_expr::json_get_text(vpnTraffic, "downloadBytes") }, { "value62", ruvia::pg_expr::json_get_text(vpnTraffic, "intervalMs") }, { "value63", ruvia::pg_expr::json_get_text(vpnTraffic, "sampleId") }, { "value64", ruvia::pg_expr::json_get_text(vpnTraffic, "month") }, { "value65", ruvia::pg_expr::json_get_text(vpnTraffic, "monthlyUploadBytes") }, { "value66", ruvia::pg_expr::json_get_text(vpnTraffic, "monthlyDownloadBytes") }, { "value67", ruvia::pg_expr::json_get_text(vpnTraffic, "day") }, { "value68", ruvia::pg_expr::json_get_text(vpnTraffic, "dailyUploadBytes") }, { "value69", ruvia::pg_expr::json_get_text(vpnTraffic, "dailyDownloadBytes") }, { "value70", ruvia::pg_expr::json_get(capability, "externalIo") }, { "value71", booleanText(ruvia::pg_expr::json_get_text(capability, "nodeIoControl")) }, { "value72", ruvia::pg_expr::json_get(capability, "protocols") }, { "value73", booleanText(ruvia::pg_expr::json_get_text(capability, "modbusGatewayConfig")) }, { "derived_output_types", booleanText(ruvia::pg_expr::json_get_text(capability, "derivedOutputTypes")) }, { "sort_order", nodeColumn(entities::EdgeNodeEntity::column_name<"sort_order">()) } }).join<entities::EdgeNodeGroupEntity>(ruvia::db_join_type::left, "group_item", (nodeColumn(entities::EdgeNodeEntity::column_name<"group_id">()) == entities::EdgeNodeGroupEntity::column<"id">("group_item").to_expr()))).join(ruvia::pg_join_type::left, latestBuilder, "firmware", ruvia::db_expr::value(true).cast(Type::boolean).is_true(), { .lateral_ = true });
    queryBuilder.add_select({ { "managed_network", ruvia::pg_expr::json_get(capability, "managedNetwork") } });
    return queryBuilder;
}

template <typename Row>
void fillNode(EdgeNodeDto& node, const Row& row, bool sessionOnline) {
    NodeStatusDto status{};
    ConfigStatusDto config{};
    config.set<"activeVersion">(row[11].template as<std::int64_t>().value_or(0));
    config.set<"desiredVersion">(row[12].template as<std::int64_t>().value_or(0));
    config.set<"state">(row[13].template as<std::string_view>().value_or(std::string_view{}));
    config.set<"message">(row[14].template as<std::string_view>().value_or(std::string_view{}));
    OutboxStatusDto outbox{};
    outbox.set<"records">(row[15].template as<std::int64_t>().value_or(0));
    outbox.set<"bytes">(row[16].template as<std::int64_t>().value_or(0));
    LogStatusDto log{};
    log.set<"level">(row[17].template as<std::string_view>().value_or(std::string_view{}));
    status.set<"online">(row[8].template as<std::string_view>().value_or(std::string_view{}) == "approved" && sessionOnline);
    status.set<"lastSeenAt">(row[9].template as<std::string_view>().value_or(std::string_view{}));
    status.set<"config">(std::move(config));
    status.set<"outbox">(std::move(outbox));
    status.set<"log">(std::move(log));
    const auto traffic = [&row](std::size_t offset) -> std::optional<TcpTrafficDto> {
        const auto upload = row[offset].template as<std::string_view>();
        const auto monthlyUpload = row[offset + 5].template as<std::string_view>();
        const auto monthlyDownload = row[offset + 6].template as<std::string_view>();
        const auto dailyUpload = row[offset + 8].template as<std::string_view>();
        const auto dailyDownload = row[offset + 9].template as<std::string_view>();
        if (!upload && !monthlyUpload && !monthlyDownload && !dailyUpload && !dailyDownload) {
            return std::nullopt;
        }
        TcpTrafficDto result{};
        if (upload) {
            result.set<"uploadBytes">(*upload);
        }
        if (const auto download = row[offset + 1].template as<std::string_view>()) {
            result.set<"downloadBytes">(*download);
        }
        if (const auto interval = row[offset + 2].template as<std::string_view>()) {
            result.set<"intervalMs">(*interval);
        }
        if (const auto sampleId = row[offset + 3].template as<std::string_view>()) {
            result.set<"sampleId">(*sampleId);
        }
        if (const auto month = row[offset + 4].template as<std::string_view>()) {
            result.set<"month">(*month);
        }
        if (monthlyUpload) {
            result.set<"monthlyUploadBytes">(*monthlyUpload);
        }
        if (monthlyDownload) {
            result.set<"monthlyDownloadBytes">(*monthlyDownload);
        }
        if (const auto day = row[offset + 7].template as<std::string_view>()) {
            result.set<"day">(*day);
        }
        if (dailyUpload) {
            result.set<"dailyUploadBytes">(*dailyUpload);
        }
        if (dailyDownload) {
            result.set<"dailyDownloadBytes">(*dailyDownload);
        }
        return result;
    };
    if (auto tcp = traffic(50)) {
        status.set<"tcpTraffic">(std::move(*tcp));
    }
    if (auto vpn = traffic(60)) {
        status.set<"vpnTraffic">(std::move(*vpn));
    }

    CapabilityDto capability{};
    const bool networkConfig = row[18].template as<bool>().value_or(false);
    const auto networkConfigVersion = row[19].template as<std::int64_t>().value_or(0);
    capability.set<"networkConfig">(networkConfig);
    capability.set<"networkConfigVersion">(networkConfigVersion);
    if (networkConfig && networkConfigVersion >= service::message::edge::managed_network::kConfigVersion) {
        if (const auto json = row[76].template as<std::string_view>()) {
            auto managed = ruvia::parse_json<service::message::edge::managed_network::Capability>(*json);
            if (managed.has_value()) {
                capability.set<"managedNetwork">(std::move(managed).value());
            }
        }
    }
    capability.set<"firmwareUpdate">(row[20].template as<bool>().value_or(false));
    capability.set<"deviceConfig">(row[21].template as<bool>().value_or(false));
    capability.set<"modemControl">(row[22].template as<bool>().value_or(false));
    capability.set<"terminal">(row[23].template as<bool>().value_or(false));
    capability.set<"logs">(row[24].template as<bool>().value_or(false));
    capability.set<"serialDebug">(row[49].template as<bool>().value_or(false));
    VpnCapabilityDto vpn{};
    vpn.set<"supportsVpn">(row[42].template as<bool>().value_or(false));
    vpn.set<"wireguardVersion">(row[43].template as<std::string_view>().value_or(std::string_view{}));
    vpn.set<"agentVersion">(row[44].template as<std::string_view>().value_or(std::string_view{}));
    vpn.set<"publicKey">(row[45].template as<std::string_view>().value_or(std::string_view{}));
    capability.set<"vpn">(std::move(vpn));
    capability.set<"externalIo">(std::move(ruvia::parse_json<ExternalIoCapabilityDto>(row[70].template as<std::string_view>().value_or("{}"))).value());
    capability.set<"nodeIoControl">(row[71].template as<bool>().value_or(false));
    capability.set<"protocols">(std::move(ruvia::parse_json<ruvia::model_array<ruvia::model_string>>(row[72].template as<std::string_view>().value_or("[]"))).value());
    capability.set<"modbusGatewayConfig">(row[73].template as<bool>().value_or(false));
    capability.set<"derivedOutputTypes">(row[74].template as<bool>().value_or(false));

    SignalDto signal{};
    signal.set<"csq">(row[28].template as<std::int64_t>().value_or(0));
    signal.set<"rssiDbm">(row[29].template as<std::int64_t>().value_or(0));
    signal.set<"percent">(row[30].template as<std::int64_t>().value_or(0));
    MobileDto mobile{};
    mobile.set<"available">(row[25].template as<bool>().value_or(false));
    mobile.set<"simState">(row[26].template as<std::string_view>().value_or(std::string_view{}));
    mobile.set<"iccid">(row[27].template as<std::string_view>().value_or(std::string_view{}));
    mobile.set<"signal">(std::move(signal));
    mobile.set<"registered">(row[31].template as<bool>().value_or(false));
    mobile.set<"registrationStatus">(row[32].template as<std::int64_t>().value_or(0));
    mobile.set<"apn">(row[33].template as<std::string_view>().value_or(std::string_view{}));
    mobile.set<"operatorName">(row[34].template as<std::string_view>().value_or(std::string_view{}));
    mobile.set<"connected">(row[35].template as<bool>().value_or(false));
    mobile.set<"ipv4">(row[36].template as<std::string_view>().value_or(std::string_view{}));

    FirmwareStatusDto firmware{};
    firmware.set<"state">(row[37].template as<std::string_view>().value_or(std::string_view{}));
    firmware.set<"progressPercent">(row[38].template as<std::int64_t>().value_or(0));
    firmware.set<"downloadedBytes">(row[39].template as<std::int64_t>().value_or(0));
    firmware.set<"totalBytes">(row[40].template as<std::int64_t>().value_or(0));
    firmware.set<"message">(row[41].template as<std::string_view>().value_or(std::string_view{}));

    node.set<"id">(row[0].template as<std::string_view>().value_or(std::string_view{}));
    node.set<"sortOrder">(row[75].template as<std::int64_t>().value_or(0));
    node.set<"imei">(row[1].template as<std::string_view>().value_or(std::string_view{}));
    node.set<"name">(row[2].template as<std::string_view>().value_or(std::string_view{}));
    node.set<"groupId">(row[46].template as<std::string_view>().value_or(std::string_view{}));
    node.set<"groupName">(row[47].template as<std::string_view>().value_or(std::string_view{}));
    node.set<"model">(row[3].template as<std::string_view>().value_or(std::string_view{}));
    node.set<"softwareVersion">(row[4].template as<std::string_view>().value_or(std::string_view{}));
    node.set<"hostname">(row[5].template as<std::string_view>().value_or(std::string_view{}));
    node.set<"architecture">(row[6].template as<std::string_view>().value_or(std::string_view{}));
    node.set<"openwrtRelease">(row[7].template as<std::string_view>().value_or(std::string_view{}));
    node.set<"enrollmentStatus">(row[8].template as<std::string_view>().value_or(std::string_view{}));
    node.set<"status">(std::move(status));
    node.set<"capability">(std::move(capability));
    node.set<"mobile">(std::move(mobile));
    node.set<"firmware">(std::move(firmware));
    ruvia::model_boxed_array<ruvia::model_string> virtualCidrs{};
    for (const auto& cidr : split(row[48].template as<std::string_view>().value_or(std::string_view{}))) {
        if (!cidr.empty()) {
            virtualCidrs.emplace_back(cidr);
        }
    }
    node.set<"vpnVirtualCidrs">(std::move(virtualCidrs));
    node.set<"createdAt">(row[10].template as<std::string_view>().value_or(std::string_view{}));
}

template <typename Query>
ruvia::task<ruvia::model_boxed_array<EdgeNodeDto>> nodeRows(service::middleware::RequestContext& c, const Query& query) {
    // 节点清单包含横向固件状态、VPN 聚合和可空流量字段，直接借用结果行，避免为每个节点再复制整份宽投影。
    const auto rows = co_await query.get_raw_many();
    ruvia::model_boxed_array<EdgeNodeDto> nodes{};
    if (rows.empty()) {
        co_return nodes;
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
        auto& node = nodes.emplace_back();
        const bool sessionOnline = index < sessions.size() && sessions[index].has_value();
        fillNode(node, rows[index], sessionOnline);
    }
    co_return nodes;
}

auto taskSelect(ruvia::db_executor database, std::string_view nodeId) {
    const auto result = entities::EdgeTaskEntity::column<"result">("task").to_expr();
    auto queryBuilder = database.repository<entities::EdgeTaskEntity>().query_builder("task");
    queryBuilder.select({ { "id", entities::EdgeTaskEntity::column<"id">("task").to_expr().cast(Type::text) }, entities::EdgeTaskEntity::column<"task_type">("task").select(), entities::EdgeTaskEntity::column<"status">("task").select(), { "message", textDefault(ruvia::pg_expr::json_get_text(result, "message")) }, { "progress_percent", safeBigInt(ruvia::pg_expr::json_get_text(result, "progressPercent"), 0) }, { "downloaded_bytes", safeBigInt(ruvia::pg_expr::json_get_text(result, "downloadedBytes"), 0) }, { "total_bytes", safeBigInt(ruvia::pg_expr::json_get_text(result, "totalBytes"), 0) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::EdgeTaskEntity::column<"created_at">("task").to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::EdgeTaskEntity::column<"updated_at">("task").to_expr() }) } }).where(entities::EdgeTaskEntity::column<"node_id">("task").to_expr() == ruvia::db_expr::value(nodeId).cast(Type::uuid)).and_where(entities::EdgeTaskEntity::column<"task_type">("task").to_expr() != ruvia::db_expr::value(service::message::edge::kIoTaskType)).order_by(entities::EdgeTaskEntity::column<"created_at">("task").desc()).limit(50);
    return queryBuilder;
}

ruvia::task<ruvia::model_boxed_array<InterfaceDto>> interfaces(service::middleware::RequestContext& c, std::string_view id) {
    const auto name = entities::EdgeNodeInterfaceEntity::column<"name">("iface").to_expr();
    const auto displayName = entities::EdgeNodeInterfaceEntity::column<"display_name">("iface").to_expr();
    const auto mac = textDefault(entities::EdgeNodeInterfaceEntity::column<"mac">("iface").to_expr());
    const auto up = entities::EdgeNodeInterfaceEntity::column<"is_up">("iface").to_expr();
    const auto bridge = entities::EdgeNodeInterfaceEntity::column<"is_bridge">("iface").to_expr();
    const auto ipv4Expr = textDefault(entities::EdgeNodeInterfaceEntity::column<"ipv4">("iface").to_expr());
    const auto prefixLength = ruvia::db_expr::coalesce({ entities::EdgeNodeInterfaceEntity::column<"prefix_length">("iface").to_expr(), ruvia::db_expr::value(0).cast(Type::integer) });
    const auto gateway = textDefault(entities::EdgeNodeInterfaceEntity::column<"gateway">("iface").to_expr());
    const auto bridgePortsJson = ruvia::db_expr::coalesce({ entities::EdgeNodeInterfaceEntity::column<"bridge_ports">("iface").to_expr(), ruvia::db_expr::value("[]").cast(Type::jsonb) });
    const auto bridgeValue = ruvia::db_expr::table_column("bridge_value", kBridgePortColumn);
    const std::array<ruvia::db_order_term, 1> bridgeOrder{ { { bridgeValue, ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };
    const auto bridgePorts = ruvia::db_expr::coalesce({ ruvia::pg_expr::ordered_aggregate("string_agg", { bridgeValue, ruvia::db_expr::value(",").cast(Type::text) }, bridgeOrder), ruvia::db_expr::value("").cast(Type::text) });
    auto queryBuilder = db(c).repository<entities::EdgeNodeInterfaceEntity>().query_builder("iface");

    const std::array<ruvia::pg_source_column, 1> sourceColumns4{ { { .name_ = kBridgePortColumn } } };
    ruvia::pg_query_builder(queryBuilder.select({ { "name", name }, { "display_name", displayName }, { "mac", mac }, { "is_up", up }, { "is_bridge", bridge }, { "ipv4", ipv4Expr }, { "prefix_length", prefixLength }, { "gateway", gateway }, { "bridge_ports", bridgePorts } })).join_function(ruvia::pg_join_type::left, ruvia::db_expr::call("jsonb_array_elements_text", { bridgePortsJson }), "bridge_value", ruvia::db_expr::value(true).cast(Type::boolean).is_true(), { .lateral_ = true, .columns_ = sourceColumns4 }).builder().where(entities::EdgeNodeInterfaceEntity::column<"node_id">("iface").to_expr() == ruvia::db_expr::value(id).cast(Type::uuid)).group_by({ name, displayName, mac, up, bridge, ipv4Expr, prefixLength, gateway }).order_by(name);
    const auto rows = co_await queryBuilder.get_many();
    ruvia::model_boxed_array<InterfaceDto> result{};
    for (const auto& row : rows) {
        auto& item = result.emplace_back();
        ruvia::model_boxed_array<ruvia::model_string> ports{};
        for (const auto& port : split(row.get<"bridge_ports">())) {
            if (!port.empty()) {
                ports.emplace_back(port);
            }
        }
        item.set<"name">(row.get<"name">())
            .set<"displayName">(row.get<"display_name">())
            .set<"mac">(row.get<"mac">())
            .set<"up">(row.get<"is_up">())
            .set<"bridge">(row.get<"is_bridge">())
            .set<"ipv4">(row.get<"ipv4">())
            .set<"prefixLength">(row.get<"prefix_length">())
            .set<"gateway">(row.get<"gateway">())
            .set<"bridgePorts">(std::move(ports));
    }
    co_return result;
}

ruvia::task<ruvia::model_boxed_array<NetworkDto>> networks(service::middleware::RequestContext& c, std::string_view id, bool supportsDhcpServer) {
    const auto name = entities::EdgeNodeNetworkEntity::column<"name">("network").to_expr();
    const auto mode = entities::EdgeNodeNetworkEntity::column<"address_mode">("network").to_expr();
    const auto device = entities::EdgeNodeNetworkEntity::column<"device">("network").to_expr();
    const auto up = entities::EdgeNodeNetworkEntity::column<"is_up">("network").to_expr();
    const auto bridge = entities::EdgeNodeNetworkEntity::column<"is_bridge">("network").to_expr();
    const auto ipv4Expr = textDefault(entities::EdgeNodeNetworkEntity::column<"ipv4">("network").to_expr());
    const auto prefixLength = ruvia::db_expr::coalesce({ entities::EdgeNodeNetworkEntity::column<"prefix_length">("network").to_expr(), ruvia::db_expr::value(0).cast(Type::integer) });
    const auto gateway = textDefault(entities::EdgeNodeNetworkEntity::column<"gateway">("network").to_expr());
    const auto dhcpServer = entities::EdgeNodeNetworkEntity::column<"dhcp_server">("network").to_expr();
    const auto bridgePortsJson = ruvia::db_expr::coalesce({ entities::EdgeNodeNetworkEntity::column<"bridge_ports">("network").to_expr(), ruvia::db_expr::value("[]").cast(Type::jsonb) });
    const auto bridgeValue = ruvia::db_expr::table_column("bridge_value", kBridgePortColumn);
    const std::array<ruvia::db_order_term, 1> bridgeOrder{ { { bridgeValue, ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };
    const auto bridgePorts = ruvia::db_expr::coalesce({ ruvia::pg_expr::ordered_aggregate("string_agg", { bridgeValue, ruvia::db_expr::value(",").cast(Type::text) }, bridgeOrder), ruvia::db_expr::value("").cast(Type::text) });
    auto queryBuilder = db(c).repository<entities::EdgeNodeNetworkEntity>().query_builder("network");

    const std::array<ruvia::pg_source_column, 1> sourceColumns5{ { { .name_ = kBridgePortColumn } } };
    ruvia::pg_query_builder(queryBuilder.select({ { "name", name }, { "address_mode", mode }, { "device", device }, { "is_up", up }, { "is_bridge", bridge }, { "ipv4", ipv4Expr }, { "prefix_length", prefixLength }, { "gateway", gateway }, { "bridge_ports", bridgePorts }, { "dhcp_server", dhcpServer } }))
        .join_function(ruvia::pg_join_type::left, ruvia::db_expr::call("jsonb_array_elements_text", { bridgePortsJson }), "bridge_value", ruvia::db_expr::value(true).cast(Type::boolean).is_true(), { .lateral_ = true, .columns_ = sourceColumns5 })
        .builder()
        .where(entities::EdgeNodeNetworkEntity::column<"node_id">("network").to_expr() == ruvia::db_expr::value(id).cast(Type::uuid))
        .group_by({ name, mode, device, up, bridge, ipv4Expr, prefixLength, gateway, dhcpServer })
        .order_by(name);
    const auto rows = co_await queryBuilder.get_many();
    ruvia::model_boxed_array<NetworkDto> result{};
    for (const auto& row : rows) {
        auto& item = result.emplace_back();
        ruvia::model_boxed_array<ruvia::model_string> ports{};
        for (const auto& port : split(row.get<"bridge_ports">())) {
            if (!port.empty()) {
                ports.emplace_back(port);
            }
        }
        item.set<"name">(row.get<"name">())
            .set<"mode">(row.get<"address_mode">())
            .set<"device">(row.get<"device">())
            .set<"up">(row.get<"is_up">())
            .set<"bridge">(row.get<"is_bridge">())
            .set<"ipv4">(row.get<"ipv4">())
            .set<"prefixLength">(row.get<"prefix_length">())
            .set<"gateway">(row.get<"gateway">())
            .set<"bridgePorts">(std::move(ports));
        if (supportsDhcpServer && !row.is_null<"dhcp_server">()) {
            item.set<"dhcpServer">(row.get<"dhcp_server">());
        }
    }
    co_return result;
}

ruvia::task<ruvia::model_boxed_array<SerialDto>> serialPorts(service::middleware::RequestContext& c, std::string_view id) {
    auto queryBuilder = db(c).repository<entities::EdgeNodeSerialEntity>().query_builder();
    queryBuilder.select({ entities::EdgeNodeSerialEntity::column<"path">().select(), entities::EdgeNodeSerialEntity::column<"display_name">().select(), entities::EdgeNodeSerialEntity::column<"available">().select(), entities::EdgeNodeSerialEntity::column<"rs485">().select() }).where(ruvia::db_expr::column(entities::EdgeNodeSerialEntity::column_name<"node_id">()) == ruvia::db_expr::value(id).cast(Type::uuid)).order_by(ruvia::db_expr::column(entities::EdgeNodeSerialEntity::column_name<"path">()));
    const auto rows = co_await queryBuilder.get_many();
    ruvia::model_boxed_array<SerialDto> result{};
    for (const auto& row : rows) {
        auto& item = result.emplace_back();
        item.set<"path">(row.get<"path">())
            .set<"displayName">(row.get<"display_name">())
            .set<"available">(row.get<"available">())
            .set<"rs485">(row.get<"rs485">());
    }
    co_return result;
}

ruvia::task<ruvia::model_boxed_array<TaskDto>> tasks(service::middleware::RequestContext& c, std::string_view id) {
    const auto rows = co_await taskSelect(db(c), id).get_many<entities::EdgeTaskSummary>();
    ruvia::model_boxed_array<TaskDto> result{};
    for (const auto& row : rows) {
        auto& item = result.emplace_back();
        item.set<"id">(row.get<"id">())
            .set<"taskType">(row.get<"task_type">())
            .set<"status">(row.get<"status">())
            .set<"message">(row.get<"message">())
            .set<"progressPercent">(row.get<"progress_percent">())
            .set<"downloadedBytes">(row.get<"downloaded_bytes">())
            .set<"totalBytes">(row.get<"total_bytes">())
            .set<"createdAt">(row.get<"created_at">())
            .set<"updatedAt">(row.get<"updated_at">());
    }
    co_return result;
}

ruvia::task<std::unordered_set<std::string>> manageableInterfaces(service::middleware::RequestContext& c, std::string_view nodeId) {
    auto queryBuilder = db(c).repository<entities::EdgeNodeInterfaceEntity>().query_builder();
    queryBuilder.select({ entities::EdgeNodeInterfaceEntity::column<"name">().select() }).where(ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"name">()) != ruvia::db_expr::value("lo").cast(Type::text)).and_where(ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"is_bridge">()).is_false());
    auto ifaceNames = co_await queryBuilder.get_scalars<std::string>();
    std::unordered_set<std::string> result;
    result.reserve(ifaceNames.size());
    for (auto& name : ifaceNames) {
        result.emplace(std::move(name));
    }
    co_return result;
}

void validateNetworkConfig(
    std::string_view name,
    std::string_view mode,
    std::string_view device,
    bool bridge,
    const std::optional<ruvia::model_array<ruvia::model_string>>& ports,
    std::string_view ip,
    std::uint32_t prefix,
    std::string_view gateway,
    const std::unordered_set<std::string>& available,
    std::unordered_set<std::string>& selected
) {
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

ruvia::task<std::int64_t> requireNetworkManagement(
    service::middleware::RequestContext& c,
    std::string_view nodeId,
    bool requireUplink,
    bool requireSwitch
) {
    const auto capability = ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"capability">());
    auto queryBuilder = db(c).repository<entities::EdgeNodeEntity>().query_builder();
    queryBuilder.select({ entities::EdgeNodeEntity::column<"enrollment_status">().select(), { "network_config", booleanText(ruvia::pg_expr::json_get_text(capability, "networkConfig")) }, { "network_config_version", safeBigInt(ruvia::pg_expr::json_get_text(capability, "networkConfigVersion"), 0) } }).where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid)).limit(1);
    if (requireUplink || requireSwitch) {
        queryBuilder.add_select({ { "managed_network", ruvia::pg_expr::json_get(capability, "managedNetwork") } });
    }
    const auto node = co_await queryBuilder.get_first<entities::NetworkCapability>();
    if (!node) {
        service::common::fail(17001, "边缘节点不存在", 404);
    }
    if (node->get<"enrollment_status">() != "approved") {
        service::common::fail(17002, "边缘节点尚未批准注册", 409);
    }
    if (!node->get<"network_config">()) {
        service::common::fail(17004, "网络配置不可用", 409);
    }
    const auto version = node->get<"network_config_version">();
    if (version < 3) {
        service::common::fail(17004, "节点代理版本过旧，请先升级后再管理网络", 409);
    }
    if (requireUplink || requireSwitch) {
        if (version < service::message::edge::managed_network::kConfigVersion) {
            service::common::fail(17004, "节点代理版本过旧，请先升级后再使用网络预设", 409);
        }
        const auto managed = ruvia::parse_json<service::message::edge::managed_network::Capability>(node->is_null<"managed_network">() ? std::string_view{ "{}" } : std::string_view(node->get<"managed_network">()));
        if (requireUplink && (!managed.has_value() || !managed.value().get<"uplinkPreference">())) {
            service::common::fail(17004, "节点未报告上行优先级支持", 409);
        }
        if (requireSwitch && (!managed.has_value() || managed.value().get<"switchPorts">().empty())) {
            service::common::fail(17004, "节点未报告可用于交换机模式的端口", 409);
        }
    }
    co_return version;
}

ruvia::task<void> createNetworkTaskAndQueue(
    service::middleware::RequestContext& c,
    std::string_view nodeId,
    std::string_view taskId,
    std::string_view uplinkPreference,
    const module_pb::NetworkConfigRequest& request
) {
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
    auto queryBuilder = db(c).repository<entities::EdgeTaskEntity>().insert_builder();
    ruvia::db_values_builder queryValues(queryColumns);
    queryValues.row({ ruvia::db_expr::value(taskId).cast(Type::uuid), ruvia::db_expr::value(nodeId).cast(Type::uuid), ruvia::db_expr::value("network"), requestJson, ruvia::db_expr::value(c.userId).cast(Type::uuid) });
    queryBuilder.insert_from(queryColumns, queryValues.query());
    (void)co_await queryBuilder.execute();
    co_await service::system::OutboxService::notifyCommitted(c);
    co_await queueControl(c, nodeId, service::message::edge::NodeOperation::QueueNetwork, request);
}

ruvia::task<module_pb::FirmwareUpdateRequest> createFirmwareTask(
    service::middleware::RequestContext& c,
    ruvia::db_transaction& transaction,
    std::string_view nodeId,
    std::string_view firmwareId,
    bool keepSettings
) {
    const std::string firmwareIdText(firmwareId);
    auto queryBuilder = transaction.repository<entities::EdgeFirmwareEntity>().query_builder("firmware");
    queryBuilder.select({ entities::EdgeFirmwareEntity::column<"sha256">("firmware").select(), entities::EdgeFirmwareEntity::column<"size_bytes">("firmware").select() }).join<entities::EdgeNodeEntity>(ruvia::db_join_type::inner, "node", entities::EdgeNodeEntity::column<"id">("node").to_expr() == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid)).where(entities::EdgeFirmwareEntity::column<"id">("firmware").to_expr() == ruvia::db_expr::value(firmwareIdText).cast(ruvia::db_data_type::uuid));
    const auto firmware = co_await queryBuilder.get_first();
    if (!firmware) {
        service::common::fail(17001, "固件不存在", 404);
    }
    const auto taskId = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
    module_pb::FirmwareUpdateRequest request;
    std::uint8_t bytes[32]{};
    if (!service::common::uuidBytes(taskId, std::span(bytes).first<16>())) {
        service::common::fail(17010, "固件请求 ID 无效", 500);
    }
    const auto requestId = binary(bytes, 16);
    if (ruvia::decode_hex(firmware->get<"sha256">(), std::as_writable_bytes(std::span(bytes))) != sizeof(bytes)) {
        service::common::fail(17010, "固件摘要无效", 500);
    }
    const auto size = firmware->get<"size_bytes">();
    if (size <= 0) {
        service::common::fail(17010, "固件请求元数据无效", 500);
    }
    request.set_request_id(requestId);
    request.set_download_url("");
    request.set_sha256(binary(bytes, 32));
    request.set_size_bytes(static_cast<std::uint64_t>(size));
    request.set_keep_settings(keepSettings);
    const std::string json = "{\"firmware_id\":\"" + firmwareIdText + "\"}";
    const std::array<std::string_view, 5> taskColumns{ entities::EdgeTaskEntity::column_name<"id">(), entities::EdgeTaskEntity::column_name<"node_id">(), entities::EdgeTaskEntity::column_name<"task_type">(), entities::EdgeTaskEntity::column_name<"request">(), entities::EdgeTaskEntity::column_name<"created_by">() };
    auto taskBuilder = transaction.repository<entities::EdgeTaskEntity>().insert_builder();
    ruvia::db_values_builder taskValues(taskColumns);
    taskValues.row({ ruvia::db_expr::value(taskId).cast(Type::uuid), ruvia::db_expr::value(nodeId).cast(Type::uuid), ruvia::db_expr::value("firmware"), ruvia::db_expr::value(json).cast(Type::jsonb), ruvia::db_expr::value(c.userId).cast(Type::uuid) });
    taskBuilder.insert_from(taskColumns, taskValues.query());
    (void)co_await taskBuilder.execute();
    co_return request;
}

ruvia::task<void> lockFirmwareStorage(ruvia::db_transaction& transaction) {
    // 与后台回收使用同一事务锁；同一 Worker 只使用此事务的连接。
    co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kFirmwareStorageClass, service::message::lock::kFirmwareStorageObject);
}

ruvia::task<std::string> findReusableFirmwareOnDisk(service::middleware::RequestContext& c, std::string_view hash, std::int64_t bytes) {
    auto queryBuilder = db(c).repository<entities::EdgeFirmwareEntity>().query_builder();
    queryBuilder.select({ { "id", ruvia::db_expr::column(entities::EdgeFirmwareEntity::column_name<"id">()).cast(Type::text) }, entities::EdgeFirmwareEntity::column<"storage_path">().select() })
        .where(ruvia::db_expr::column(entities::EdgeFirmwareEntity::column_name<"sha256">()) == hash)
        .and_where(ruvia::db_expr::column(entities::EdgeFirmwareEntity::column_name<"size_bytes">()) == bytes)
        .order_by(ruvia::db_expr::column(entities::EdgeFirmwareEntity::column_name<"created_at">()), ruvia::order_direction::desc);
    auto candidates = co_await queryBuilder.get_many();
    if (candidates.empty()) {
        co_return std::string{};
    }
    std::vector<std::pair<std::string, std::string>> files;
    files.reserve(candidates.size());
    for (auto& row : candidates) {
        files.emplace_back(std::move(row).take<"id">(), std::move(row).take<"storage_path">());
    }
    co_return (co_await ruvia::run_blocking_joined(
                   c.worker(),
                   [files = std::move(files), expected = static_cast<std::uint64_t>(bytes)]() -> std::string {
                       for (const auto& [id, storagePath] : files) {
                           const std::filesystem::path path(storagePath);
                           std::error_code error;
                           if (std::filesystem::is_regular_file(std::filesystem::symlink_status(path, error)) && !error &&
                               std::filesystem::file_size(path, error) == expected && !error) {
                               return id;
                           }
                       }
                       return {};
                   },
                   { .stop_token_ = c.stop_token() }
               ))
        .take_value();
}

ruvia::task<bool> firmwareRecordExists(ruvia::db_transaction& transaction, std::string_view id) {
    ruvia::db_find_options options;
    options.where_ = ruvia::db_expr::column(entities::EdgeFirmwareEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid);
    co_return co_await transaction.repository<entities::EdgeFirmwareEntity>().exists(options);
}

template <typename Fill = void (*)(service::message::serial_debug::Request&)>
ruvia::task<std::string> serialOperation(
    debug::EventContext& c,
    std::string_view nodeId,
    std::string_view sessionId,
    std::string_view connectionId,
    std::string_view operation,
    Fill fill = [](service::message::serial_debug::Request&) {
    }
) {
    if (!ruvia::uuid::try_parse(connectionId) ||
        (!sessionId.empty() && !ruvia::uuid::try_parse(sessionId))) {
        service::common::fail(17021, "串口会话身份无效", 400);
    }
    if (operation == "serial-open") {
        co_await requireNodeAccess(c, nodeId, "control");
    }
    service::message::serial_debug::Request request{};
    request.set<"nodeId">(nodeId).set<"userId">(c.userId).set<"connectionId">(connectionId).set<"sessionId">(sessionId);
    fill(request);
    co_return co_await service::common::requirePort<service::common::EdgeControlPort>(c, "Edge control port is not registered")
        .executeSerialOperation(c.connection, operation, request);
}

template <typename Fill = void (*)(service::message::terminal::Request&)>
ruvia::task<std::string> terminalOperation(
    debug::EventContext& c,
    std::string_view nodeId,
    std::string_view sessionId,
    std::string_view connectionId,
    std::string_view operation,
    Fill fill = [](service::message::terminal::Request&) {
    }
) {
    if (operation == "terminal-open") {
        co_await requireNodeAccess(c, nodeId, "control");
    }
    service::message::terminal::Request request{};
    request.set<"nodeId">(nodeId).set<"sessionId">(sessionId).set<"connectionId">(connectionId).set<"userId">(c.userId);
    fill(request);
    co_return co_await service::common::requirePort<service::common::EdgeControlPort>(c, "Edge control port is not registered")
        .executeTerminalOperation(c.connection, operation, request);
}

template <typename Body>
std::shared_ptr<debug::TerminalSession> terminalSession(debug::EventContext& c, const Body& body) {
    const auto found = c.resources.find("terminal:" + std::string(body.template get<"sessionId">().view()));
    const auto session = found == c.resources.end() ? nullptr : std::dynamic_pointer_cast<debug::TerminalSession>(found->second);
    if (!session || session->owner != c.userId || session->node != body.template get<"id">().view() || session->lifetime.stop_requested()) {
        throw debug::EventError(kTerminalConflictErrorCode, "终端已结束或不属于当前连接");
    }
    c.bindLifetime(session->lifetime);
    return session;
}

std::shared_ptr<debug::SerialSession> serialSession(debug::EventContext& c, std::string_view node, std::string_view id) {
    const auto found = c.resources.find("serial:" + std::string(id));
    const auto session = found == c.resources.end() ? nullptr : std::dynamic_pointer_cast<debug::SerialSession>(found->second);
    if (!session || session->owner != c.userId || session->node != node || session->lifetime.stop_requested()) {
        throw debug::EventError(kSerialConflictErrorCode, "串口会话已结束或不属于当前连接");
    }
    return session;
}

ruvia::task<void> releaseResource(debug::EventContext& c, const std::string& key, debug::ConnectionResource& resource) {
    try {
        co_await resource.close(c);
        c.resources.erase(key);
    } catch (const std::exception& error) {
        LOG_WARN << "edge debug resource " << key << " close failed: " << error.what();
    }
}

ruvia::task<bool> terminalInputAcknowledged(debug::EventContext& c, const debug::TerminalSession& session, std::uint64_t sequence) {
    const auto reply = co_await terminalOperation(c, session.node, session.id, session.connection, "terminal-input-status", [sequence](service::message::terminal::Request& request) {
        request.set<"sequence">(static_cast<std::int64_t>(sequence));
    });
    const auto status = [&reply] {
        try {
            return std::move(ruvia::parse_json<service::message::terminal::InputStatusReply>(reply)).value();
        } catch (const std::invalid_argument&) {
            service::common::fail(17023, "终端确认格式无效", 502);
        }
    }();
    co_return status.get<"acknowledged">();
}

ruvia::task<void> writeTerminalChunk(debug::EventContext& c, debug::TerminalSession& session, const std::string& content, std::uint64_t next) {
    const auto hub = c.worker_state<std::shared_ptr<service::common::LivePort>>();
    if (!hub) {
        throw std::runtime_error("edge terminal input ack watcher requires the Worker live port");
    }
    const auto topic = service::message::terminal::terminalAckTopic(c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, session.node, session.id);
    const ruvia::operation_deadline deadline{ std::chrono::seconds(15) };
    service::utils::WorkerWake wake(c.worker());
    service::utils::WorkerWake confirmWake(c.worker());
    const auto watcher = hub->watch(
        std::vector<std::string>{ topic },
        [&wake](std::string_view, std::string_view) {
            wake.notify();
        },
        [&wake, &confirmWake](bool) {
            confirmWake.notify();
            wake.notify();
        }
    );
    bool sent = false;
    while (!c.stop_token().stop_requested() && !deadline.expired()) {
        while (!watcher->confirmed() && !c.stop_token().stop_requested() && !deadline.expired()) {
            const auto status = co_await confirmWake.wait({ .timeout_ = deadline.timeout(), .stop_token_ = c.stop_token() });
            if (status != ruvia::wait_status::value) {
                break;
            }
        }
        if (!watcher->confirmed() || deadline.expired() || c.stop_token().stop_requested()) {
            break;
        }
        if (!sent) {
            (void)co_await terminalOperation(c, session.node, session.id, session.connection, "terminal-write", [&content, next](service::message::terminal::Request& request) {
                request.set<"content">(content).set<"sequence">(static_cast<std::int64_t>(next));
            });
            sent = true;
        }
        while (!c.stop_token().stop_requested() && !deadline.expired() && watcher->confirmed()) {
            bool transientError = false;
            try {
                if (co_await terminalInputAcknowledged(c, session, next)) {
                    co_return;
                }
            } catch (const ruvia::redis_error& error) {
                if (error.code() != ruvia::backend_error_code::io_error &&
                    error.code() != ruvia::backend_error_code::timeout) {
                    throw;
                }
                LOG_DEBUG << "edge terminal input ack check interrupted: " << error.what();
                transientError = true;
            }
            if (transientError) {
                (void)co_await ruvia::sleep_for(c.worker(), std::chrono::milliseconds(50), c.stop_token());
                continue;
            }
            const auto status = co_await wake.wait({ .timeout_ = deadline.timeout(), .stop_token_ = c.stop_token() });
            if (status == ruvia::wait_status::cancelled) {
                service::common::fail(17022, "终端输入已取消", 409);
            }
            if (status != ruvia::wait_status::value) {
                break;
            }
        }
    }
    if (c.stop_token().stop_requested()) {
        service::common::fail(17022, "终端输入已取消", 409);
    }
    if (sent && co_await terminalInputAcknowledged(c, session, next)) {
        co_return;
    }
    service::common::fail(17024, "终端输入确认超时", 504);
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
            service::common::fail(17022, "终端输入已取消", 409);
        }
        const auto part = std::string_view(bytes).substr(offset, std::min<std::size_t>(4096, bytes.size() - offset));
        const auto next = ++session.inputSequence;
        if (next > 9007199254740991ULL) {
            service::common::fail(17022, "终端输入序号已耗尽", 409);
        }
        const auto content = ruvia::base64_encode(part);
        co_await writeTerminalChunk(c, session, content, next);
    }
}

} // namespace

// ===== debug session resource close =====

namespace debug {

ruvia::task<void> TerminalSession::close(EventContext& c) {
    (void)co_await terminalOperation(c, node, id, connection, "terminal-close");
}

ruvia::task<void> SerialSession::close(EventContext& c) {
    (void)co_await serialOperation(c, node, id, connection, "serial-close");
}

} // namespace debug

// ===== EdgeService =====

ruvia::task<std::string> EdgeService::dtuChannels(service::middleware::RequestContext& c, std::string_view nodeId) {
    co_await requireNodeAccess(c, nodeId, "read");
    auto nodeBuilder = db(c).repository<entities::EdgeNodeEntity>().query_builder();
    nodeBuilder.select({ { "capability", booleanText(ruvia::pg_expr::json_get_text(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"capability">()), "dtu")) } }).where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid));
    const auto supported = co_await nodeBuilder.get_scalar<bool>();
    if (!supported) {
        service::common::fail(17001, "边缘节点不存在", 404);
    }
    std::string result = *supported ? "{\"supported\":true,\"channels\":[" : "{\"supported\":false,\"channels\":[";
    auto queryBuilder = db(c).repository<entities::EdgeDtuEntity>().query_builder();
    const auto mergedChannel = ruvia::pg_expr::jsonb_set(
                                   ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"config">()),
                                   { "status" },
                                   ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"status">())
    )
                                   .cast(Type::text);
    queryBuilder.select({ { "channel", mergedChannel } }).where(ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid)).order_by(ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"channel_id">()));
    bool first = true;
    for (const auto& channel : co_await queryBuilder.get_scalars<std::string>()) {
        if (!first) {
            result += ',';
        }
        first = false;
        result += channel;
    }
    co_return result + "]}";
}

ruvia::task<IoStateDto> EdgeService::ioState(service::middleware::RequestContext& c, std::string_view nodeId) {
    co_await requireNodeAccess(c, nodeId, "read");
    const auto io = co_await redis(c).mget(service::message::edge::sessionKey(nodeId), service::message::edge::ioStateKey(nodeId));
    auto database = db(c);
    co_return co_await loadIoState(database, nodeId, io[0], io[1]);
}

ruvia::task<TaskDto> EdgeService::controlIo(service::middleware::RequestContext& c, std::string_view nodeId, const IoControlBody& body) {
    using Task = entities::EdgeTaskEntity;
    co_await requireNodeAccess(c, nodeId, "control");
    const auto id = body.get<"idempotencyKey">().view();
    const auto channel = body.get<"channel">().view();
    const auto sessionKey = service::message::edge::sessionKey(nodeId);
    const auto preLease = co_await redis(c).get(sessionKey);
    if (!preLease || preLease->empty()) {
        service::common::fail(17004, "节点离线、状态尚未就绪或固件不支持节点 IO 控制", 409);
    }
    // 同时读取会话与快照；持有事务连接时只查询数据库，命令仍绑定原会话。
    const auto io = co_await redis(c).mget(sessionKey, service::message::edge::ioStateKey(nodeId));
    TaskDto answer{};
    answer.set<"id">(id).set<"taskType">(service::message::edge::kIoTaskType);
    const auto deadline = co_await db(c).in_transaction([&c, nodeId, &body, id, channel, &preLease, &io, &answer](ruvia::db_transaction& transaction) -> ruvia::task<std::optional<std::int64_t>> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        ruvia::db_find_options existing;
        existing.where_ = Task::column<"id">() == id;
        if (const auto previous = co_await transaction.repository<Task>().find_first(existing)) {
            if (previous->get<"node_id">() != nodeId || std::string_view(previous->get<"created_by">()) != std::string_view(c.userId) || previous->get<"task_type">() != service::message::edge::kIoTaskType) {
                service::common::fail(17006, "该操作标识已被其他请求使用", 409);
            }
            const auto request = std::move(ruvia::parse_json<service::message::edge::IoTaskRequest>(previous->get<"request">())).value();
            if (request.get<"channel">().view() != channel || request.get<"value">() != body.get<"value">()) {
                service::common::fail(17006, "该操作标识已被其他请求使用", 409);
            }
            answer.set<"status">(previous->get<"status">());
            co_return std::nullopt;
        }
        const auto state = co_await loadIoState(transaction, nodeId, io[0], io[1]);
        if (!state.get<"online">() || !state.get<"current">() || !state.get<"controlSupported">()) {
            service::common::fail(17004, "节点离线、状态尚未就绪或固件不支持节点 IO 控制", 409);
        }
        const auto& channels = state.get<"channels">();
        const auto target = std::ranges::find_if(channels, [&](const IoChannelDto& row) {
            return row.get<"state">().get<"channel">().view() == channel;
        });
        if (target == channels.end() || target->get<"state">().get<"kind">().view() != "DO" || !target->get<"state">().get<"available">() || !target->get<"state">().get<"controllable">()) {
            service::common::fail(17004, "该 IO 通道不可控制", 409);
        }
        if (!target->get<"bindings">().empty() || target->get<"pending">()) {
            service::common::fail(17006, "该 IO 通道已绑定设备或有未完成的控制操作", 409);
        }
        if (preLease != io[0]) {
            service::common::fail(17019, "节点会话已变化，请刷新后重试", 409);
        }
        ruvia::db_query clock;
        clock.select({ (ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ruvia::pg_expr::clock_timestamp()) * ruvia::db_expr::value(std::int64_t{ 1000 })).cast(Type::big_int).as("now") });
        const auto times = co_await transaction.query(clock);
        const auto startBefore = times.front()[0].as<std::int64_t>().value() + 10000;
        service::message::edge::IoTaskRequest request{};
        request.set<"channel">(channel).set<"value">(body.get<"value">()).set<"session">(*preLease).set<"startBeforeMs">(startBefore);
        const auto json = ruvia::to_json(request);
        Task task;
        task.set<"id">(id).set<"node_id">(nodeId).set<"task_type">(service::message::edge::kIoTaskType).set<"created_by">(c.userId).set<"request">(std::string_view(json.data(), json.size()));
        (void)co_await transaction.repository<Task>().insert(task);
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
    value->mutable_expected()->set_string_value(body.get<"value">() ? "1" : "0");
    co_await queueControl(c, nodeId, service::message::edge::NodeOperation::QueueIo, command);
    answer.set<"status">("pending");
    co_return answer;
}

ruvia::task<void> EdgeService::saveDtuChannel(service::middleware::RequestContext& c, std::string_view nodeId, const DtuChannelBody& body) {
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
    const auto eventId = co_await db(c).in_transaction([&c, nodeId, channelId, &config, mode, &body, &encoded](ruvia::db_transaction& transaction) -> ruvia::task<std::string> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        auto lockBuilder = transaction.repository<entities::EdgeNodeEntity>().query_builder();
        lockBuilder.select({ entities::EdgeNodeEntity::column<"id">().select() }).where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid)).lock({ .mode_ = ruvia::db_row_lock::update });
        (void)co_await lockBuilder.get_scalar<std::string>();
        auto existingBuilder = transaction.repository<entities::EdgeDtuEntity>().query_builder();
        existingBuilder.select({ { "channel_id", ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"channel_id">()).cast(Type::text) }, entities::EdgeDtuEntity::column<"wire_hex">().select() }).where(ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid));
        const auto rows = co_await existingBuilder.get_many();
        bool found = false;
        for (const auto& row : rows) {
            if (row.get<"channel_id">() == channelId) {
                found = true;
                continue;
            }
            if (!config.enabled()) {
                continue;
            }
            const std::string_view encodedOther = row.get<"wire_hex">();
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
        auto saveBuilder = transaction.repository<entities::EdgeDtuEntity>().insert_builder();
        ruvia::db_values_builder saveValues(saveColumns);
        const auto serializedConfig = ruvia::to_json(body);
        saveValues.row({ ruvia::db_expr::value(nodeId).cast(Type::uuid), ruvia::db_expr::value(channelId).cast(Type::uuid), ruvia::db_expr::value(serializedConfig).cast(Type::jsonb), ruvia::db_expr::value(encoded) });
        ruvia::db_conflict_options conflict;

        const std::array<ruvia::borrowed_text, 2> conflictColumns1{ { entities::EdgeDtuEntity::column_name<"node_id">(), entities::EdgeDtuEntity::column_name<"channel_id">() } };
        conflict.conflict_target_ = conflictColumns1;

        const std::array<ruvia::db_assignment, 3> conflictUpdates2{ { entities::EdgeDtuEntity::column<"config">().set_excluded(), entities::EdgeDtuEntity::column<"wire_hex">().set_excluded(), entities::EdgeDtuEntity::column<"status">().set(ruvia::db_expr::value("{}").cast(Type::jsonb)) } };
        conflict.update_set_ = conflictUpdates2;

        saveBuilder.insert_from(saveColumns, saveValues.query()).on_conflict(conflict);
        (void)co_await saveBuilder.execute();
        co_return co_await service::common::stageEdgeSnapshot(c, transaction, nodeId, c.userId);
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    try {
        (void)co_await service::common::queueEdgeSnapshot(c, eventId);
    } catch (...) {
        service::common::fail(17005, "配置已保存，下发未成功，请点击同步配置重试", 502);
    }
}

ruvia::task<void> EdgeService::deleteDtuChannel(service::middleware::RequestContext& c, std::string_view nodeId, std::string_view channelId) {
    co_await requireNodeAccess(c, nodeId, "write");
    const auto eventId = co_await db(c).in_transaction([&c, nodeId, channelId](ruvia::db_transaction& transaction) -> ruvia::task<std::string> {
        auto queryBuilder = transaction.repository<entities::EdgeDtuEntity>().delete_builder();
        queryBuilder.where(ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeDtuEntity::column_name<"channel_id">()) == ruvia::db_expr::value(channelId).cast(Type::uuid));
        if ((co_await queryBuilder.execute()).affected_rows() == 0) {
            co_return std::string{};
        }
        co_return co_await service::common::stageEdgeSnapshot(c, transaction, nodeId, c.userId);
    });
    if (eventId.empty()) {
        co_return;
    }
    co_await service::system::OutboxService::notifyCommitted(c);
    try {
        (void)co_await service::common::queueEdgeSnapshot(c, eventId);
    } catch (...) {
        service::common::fail(17005, "配置已删除，下发未成功，请点击同步配置重试", 502);
    }
}

ruvia::task<void> EdgeService::syncNode(service::middleware::RequestContext& c, std::string_view nodeId) {
    co_await requireNodeAccess(c, nodeId, "control");
    const auto eventId = co_await db(c).in_transaction([&c, nodeId](ruvia::db_transaction& transaction) {
        return service::common::stageEdgeSnapshot(c, transaction, nodeId, c.userId, true);
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    (void)co_await service::common::queueEdgeSnapshot(c, eventId);
}

ruvia::task<void> EdgeService::reorderNodes(service::middleware::RequestContext& c, const ReorderNodesBody& body) {
    co_await service::middleware::authPort(c).requirePermission(c, c.userId, "iot:edge:edit");
    const auto& entries = body.get<"nodeIds">();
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
        auto nodes = transaction.repository<entities::EdgeNodeEntity>().query_builder();
        nodes.with("locked_nodes", locked).from_cte("locked_nodes").select({ { "id", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()).cast(Type::text) }, { "sort_order", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"sort_order">()) } }).order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"sort_order">())).add_order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"created_at">()), ruvia::order_direction::desc).add_order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()));
        const auto rows = co_await nodes.get_many();
        std::vector<std::size_t> requestedRows(entries.size());
        std::size_t selected = 0;
        for (std::size_t index = 0; index < rows.size(); ++index) {
            if (const auto found = requested.find(rows[index].get<"id">()); found != requested.end()) {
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
            if (requested.contains(rows[index].get<"id">())) {
                changed = changed || requestedRows[selected] != index;
                ++selected;
            }
        }
        if (!changed) {
            co_return false;
        }
        selected = 0;
        for (std::size_t index = 0; index < rows.size(); ++index) {
            const auto source = requested.contains(rows[index].get<"id">())
                ? requestedRows[selected++]
                : index;
            if (rows[source].get<"sort_order">() == static_cast<std::int32_t>(index)) {
                continue;
            }
            auto ordered = transaction.repository<entities::EdgeNodeEntity>().update_builder();
            ordered.set(entities::EdgeNodeEntity::column<"sort_order">().set(static_cast<std::int32_t>(index)))
                .where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(rows[source].get<"id">()).cast(Type::uuid));
            (void)co_await ordered.execute();
        }
        co_return true;
    });
    if (reordered) {
        co_await service::system::OutboxService::notifyCommitted(c);
    }
}

ruvia::task<ruvia::model_boxed_array<EdgeNodeDto>> EdgeService::inventory(service::middleware::RequestContext& c) {
    auto query = nodeSelect(db(c));
    co_await applyEdgeNodeScope(c, query);
    query.order_by(entities::EdgeNodeEntity::column<"sort_order">("node").asc())
        .add_order_by(entities::EdgeNodeEntity::column<"created_at">("node").desc())
        .add_order_by(entities::EdgeNodeEntity::column<"id">("node").asc());
    co_return co_await nodeRows(c, query);
}

ruvia::task<ruvia::model_boxed_array<EdgeNodeDto>> EdgeService::inventory(service::middleware::RequestContext& c, const service::message::live::ChangeSet::Ids& ids) {
    auto query = nodeSelect(db(c));
    const auto values = service::common::changeUuids(ids);
    if (values.empty()) {
        co_return ruvia::model_boxed_array<EdgeNodeDto>{};
    }
    query.where(entities::EdgeNodeEntity::column<"id">("node").in(values));
    co_await applyEdgeNodeScope(c, query);
    query.order_by(entities::EdgeNodeEntity::column<"sort_order">("node").asc())
        .add_order_by(entities::EdgeNodeEntity::column<"created_at">("node").desc())
        .add_order_by(entities::EdgeNodeEntity::column<"id">("node").asc());
    co_return co_await nodeRows(c, query);
}

ruvia::task<std::optional<service::message::live::ChangeSet::Ids>> EdgeService::changedNodeIds(
    service::middleware::RequestContext& c,
    const service::message::live::ChangeSet& changes,
    const service::message::live::ChangeSet::Ids& vpnNodes
) {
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
        const auto groups = service::common::changeUuids(**ids);
        if (!groups.empty()) {
            auto queryBuilder = db(c).repository<entities::EdgeNodeEntity>().query_builder();
            queryBuilder.select({ { "id", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()).cast(Type::text) } }).where(entities::EdgeNodeEntity::column<"group_id">().in(groups));
            for (auto& id : co_await queryBuilder.get_scalars<std::string>()) {
                result.emplace(std::move(id));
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

ruvia::task<service::message::live::ChangeSet::Ids> EdgeService::networkNodes(
    service::middleware::RequestContext& c,
    const service::message::live::ChangeSet::Ids& networks
) {
    service::message::live::ChangeSet::Ids result;
    const auto values = service::common::changeUuids(networks);
    if (values.empty()) {
        co_return result;
    }
    const auto node = ruvia::db_expr::column(service::common::entities::VpnPeerEntity::column_name<"edge_node_id">());
    auto queryBuilder = db(c).repository<service::common::entities::VpnPeerEntity>().query_builder();
    queryBuilder.select({ { "edge_node_id", ruvia::db_expr(node).cast(Type::text) } }).where(service::common::entities::VpnPeerEntity::column<"network_id">().in(values)).and_where(node.is_not_null());
    for (auto& id : co_await queryBuilder.get_scalars<std::string>()) {
        result.emplace(std::move(id));
    }
    co_return result;
}

ruvia::task<service::message::live::ChangeSet::Ids> EdgeService::nodeNetworks(
    service::middleware::RequestContext& c,
    std::string_view nodeId
) {
    service::message::live::ChangeSet::Ids result;
    auto queryBuilder = db(c).repository<service::common::entities::VpnPeerEntity>().query_builder();
    queryBuilder.select({ { "network_id", ruvia::db_expr::column(service::common::entities::VpnPeerEntity::column_name<"network_id">()).cast(Type::text) } }).where(ruvia::db_expr::column(service::common::entities::VpnPeerEntity::column_name<"edge_node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid));
    for (auto& id : co_await queryBuilder.get_scalars<std::string>()) {
        result.emplace(std::move(id));
    }
    co_return result;
}

ruvia::task<std::string> EdgeService::vpnState(service::middleware::RequestContext& c, std::string_view nodeId) {
    co_await service::middleware::authPort(c).requirePermission(c, c.userId, "iot:vpn:query");
    co_await requireNodeAccess(c, nodeId, "read");
    const auto peers = co_await service::vpn::VpnService::peers(c, std::nullopt, nodeId);
    const auto routes = co_await service::vpn::VpnService::routes(c, std::nullopt, nodeId);
    co_return "{\"peers\":" + peers + ",\"routes\":" + routes + "}";
}

ruvia::task<EdgePageDto> EdgeService::list(
    service::middleware::RequestContext& c,
    std::int64_t page,
    std::int64_t pageSize,
    std::optional<std::string_view> keyword,
    std::optional<std::string_view> status,
    std::optional<std::string_view> groupId
) {
    page = std::max<std::int64_t>(1, page);
    pageSize = std::clamp<std::int64_t>(pageSize, 1, 100);
    if (page - 1 > std::numeric_limits<std::int64_t>::max() / pageSize) {
        service::common::fail(17003, "分页范围无效", 400);
    }
    auto countBuilder = db(c).repository<entities::EdgeNodeEntity>().query_builder("node");
    countBuilder.join<entities::EdgeNodeGroupEntity>(ruvia::db_join_type::left, "group_item", entities::EdgeNodeEntity::column<"group_id">("node") == entities::EdgeNodeGroupEntity::column<"id">("group_item"));
    applyNodeFilters(countBuilder, keyword, status, groupId);
    co_await applyEdgeNodeScope(c, countBuilder);
    const auto total = static_cast<std::int64_t>(co_await countBuilder.get_count());

    auto query = nodeSelect(db(c));
    applyNodeFilters(query, keyword, status, groupId);
    co_await applyEdgeNodeScope(c, query);
    query.order_by(entities::EdgeNodeEntity::column<"sort_order">("node").asc())
        .add_order_by(entities::EdgeNodeEntity::column<"created_at">("node").desc())
        .add_order_by(entities::EdgeNodeEntity::column<"id">("node").asc())
        .limit(static_cast<std::uint64_t>(pageSize))
        .offset(static_cast<std::uint64_t>((page - 1) * pageSize));
    auto nodes = co_await nodeRows(c, query);
    EdgePageDto result{};
    result.set<"list">(std::move(nodes))
        .set<"total">(total)
        .set<"page">(page)
        .set<"pageSize">(pageSize)
        .set<"totalPages">(total == 0 ? 0 : (total + pageSize - 1) / pageSize);
    co_return result;
}

ruvia::task<ruvia::model_boxed_array<EdgeGroupDto>> EdgeService::groups(service::middleware::RequestContext& c) {
    const auto groupId = entities::EdgeNodeGroupEntity::column<"id">("group_item").to_expr();
    const auto parentId = entities::EdgeNodeGroupEntity::column<"parent_id">("group_item").to_expr();
    const auto name = entities::EdgeNodeGroupEntity::column<"name">("group_item").to_expr();
    const auto status = entities::EdgeNodeGroupEntity::column<"status">("group_item").to_expr();
    const auto sortOrder = entities::EdgeNodeGroupEntity::column<"sort_order">("group_item").to_expr();
    const auto remark = entities::EdgeNodeGroupEntity::column<"remark">("group_item").to_expr();
    auto queryBuilder = db(c).repository<entities::EdgeNodeGroupEntity>().query_builder("group_item");
    queryBuilder.select({ { "id", ruvia::db_expr(groupId).cast(ruvia::db_data_type::text) }, { "name", name }, { "parent_id", ruvia::db_expr::coalesce({ ruvia::db_expr(parentId).cast(ruvia::db_data_type::text), ruvia::db_expr::value("").cast(ruvia::db_data_type::text) }) }, { "status", status }, { "sort_order", sortOrder }, { "remark", ruvia::db_expr::coalesce({ remark, ruvia::db_expr::value("").cast(ruvia::db_data_type::text) }) }, { "node_count", ruvia::db_expr::count(entities::EdgeNodeEntity::column<"id">("node").to_expr()) } }).join<entities::EdgeNodeEntity>(ruvia::db_join_type::left, "node", (entities::EdgeNodeEntity::column<"group_id">("node").to_expr() == groupId)).where(entities::EdgeNodeGroupEntity::column<"deleted_at">("group_item").is_null()).group_by({ groupId, name, parentId, status, sortOrder, remark }).order_by(sortOrder).add_order_by(groupId);
    const auto rows = co_await queryBuilder.get_many<entities::EdgeGroupSummary>();
    ruvia::model_boxed_array<EdgeGroupDto> result{};
    for (const auto& row : rows) {
        auto& item = result.emplace_back();
        item.set<"id">(row.get<"id">());
        item.set<"name">(row.get<"name">());
        item.set<"parentId">(row.get<"parent_id">());
        item.set<"status">(row.get<"status">());
        item.set<"sortOrder">(row.get<"sort_order">());
        item.set<"remark">(row.get<"remark">());
        item.set<"nodeCount">(row.get<"node_count">());
    }
    co_return result;
}

ruvia::task<void> EdgeService::createGroup(service::middleware::RequestContext& c, const EdgeGroupBody& body) {
    const auto name = std::string(body.get<"name">().view());
    const auto parentId = body.get<"parentId">()
        ? std::string(body.get<"parentId">()->view())
        : std::string{};
    co_await validateGroupParent(c, parentId, {});
    auto duplicateBuilder = db(c).repository<entities::EdgeNodeGroupEntity>().query_builder();
    duplicateBuilder.where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"name">()) == name).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null());
    if (co_await duplicateBuilder.get_exists()) {
        service::common::fail(17002, "边缘节点分组名称已存在", 409);
    }
    const auto status = body.get<"status">()
        ? std::string(body.get<"status">()->view())
        : std::string{ "enabled" };
    const auto sortOrder = body.get<"sortOrder">();
    const auto remark = body.get<"remark">()
        ? std::string(body.get<"remark">()->view())
        : std::string{};
    const auto groupId = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
    const std::array<std::string_view, 7> queryColumns{ entities::EdgeNodeGroupEntity::column_name<"id">(), entities::EdgeNodeGroupEntity::column_name<"name">(), entities::EdgeNodeGroupEntity::column_name<"parent_id">(), entities::EdgeNodeGroupEntity::column_name<"status">(), entities::EdgeNodeGroupEntity::column_name<"sort_order">(), entities::EdgeNodeGroupEntity::column_name<"remark">(), entities::EdgeNodeGroupEntity::column_name<"created_by">() };
    auto queryBuilder = db(c).repository<entities::EdgeNodeGroupEntity>().insert_builder();
    ruvia::db_values_builder queryValues(queryColumns);
    queryValues.row({ ruvia::db_expr::value(groupId).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(name), sql::nullableUuid(parentId), ruvia::db_expr::value(status).cast({ .custom_name_ = "status_enum" }), ruvia::db_expr::value(sortOrder).cast(ruvia::db_data_type::integer), nullableText(remark), ruvia::db_expr::value(c.userId).cast(ruvia::db_data_type::uuid) });
    queryBuilder.insert_from(queryColumns, queryValues.query());
    (void)co_await queryBuilder.execute();
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<void> EdgeService::updateGroup(service::middleware::RequestContext& c, std::string_view id, const EdgeGroupBody& body) {
    auto currentBuilder = db(c).repository<entities::EdgeNodeGroupEntity>().query_builder();
    currentBuilder.where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null());
    if (!co_await currentBuilder.get_exists()) {
        service::common::fail(17001, "边缘节点分组不存在", 404);
    }
    const auto name = std::string(body.get<"name">().view());
    const auto parentId = body.get<"parentId">()
        ? std::string(body.get<"parentId">()->view())
        : std::string{};
    co_await validateGroupParent(c, parentId, id);
    auto duplicateBuilder = db(c).repository<entities::EdgeNodeGroupEntity>().query_builder();
    duplicateBuilder.where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"name">()) == name).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()) != ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null());
    if (co_await duplicateBuilder.get_exists()) {
        service::common::fail(17002, "边缘节点分组名称已存在", 409);
    }
    const auto status = body.get<"status">()
        ? std::string(body.get<"status">()->view())
        : std::string{ "enabled" };
    const auto sortOrder = body.get<"sortOrder">();
    const auto remark = body.get<"remark">()
        ? std::string(body.get<"remark">()->view())
        : std::string{};
    auto queryBuilder = db(c).repository<entities::EdgeNodeGroupEntity>().update_builder();
    queryBuilder.set(entities::EdgeNodeGroupEntity::column<"name">().set(name)).set(entities::EdgeNodeGroupEntity::column<"parent_id">().set(sql::nullableUuid(parentId))).set(entities::EdgeNodeGroupEntity::column<"status">().set(ruvia::db_expr::value(status).cast({ .custom_name_ = "status_enum" }))).set(entities::EdgeNodeGroupEntity::column<"sort_order">().set(ruvia::db_expr::value(sortOrder).cast(ruvia::db_data_type::integer))).set(entities::EdgeNodeGroupEntity::column<"remark">().set(nullableText(remark))).set(entities::EdgeNodeGroupEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null());
    (void)co_await queryBuilder.execute();
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<void> EdgeService::removeGroup(service::middleware::RequestContext& c, std::string_view id) {
    auto currentBuilder = db(c).repository<entities::EdgeNodeGroupEntity>().query_builder();
    currentBuilder.where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null());
    if (!co_await currentBuilder.get_exists()) {
        service::common::fail(17001, "边缘节点分组不存在", 404);
    }

    const auto targetId = entities::EdgeNodeGroupEntity::column<"id">("target").to_expr();
    ruvia::db_query child;
    child.select(ruvia::db_expr::value(1).cast(ruvia::db_data_type::integer))
        .from(entities::EdgeNodeGroupEntity::table_name(), "child")
        .where(entities::EdgeNodeGroupEntity::column<"parent_id">("child").to_expr() == targetId)
        .and_where(entities::EdgeNodeGroupEntity::column<"deleted_at">("child").is_null())
        .limit(1);
    ruvia::db_query node;
    node.select(ruvia::db_expr::value(1).cast(ruvia::db_data_type::integer))
        .from(entities::EdgeNodeEntity::table_name(), "node")
        .where(entities::EdgeNodeEntity::column<"group_id">("node").to_expr() == targetId)
        .limit(1);
    auto removalBuilder = db(c).repository<entities::EdgeNodeGroupEntity>().update_builder("target");
    removalBuilder.set(entities::EdgeNodeGroupEntity::column<"deleted_at">().set_now()).set(entities::EdgeNodeGroupEntity::column<"updated_at">().set_now()).where(targetId == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(entities::EdgeNodeGroupEntity::column<"deleted_at">("target").is_null()).and_where(ruvia::db_predicate::not_exists(child)).and_where(ruvia::db_predicate::not_exists(node));
    const auto removed = co_await removalBuilder.execute();
    if (removed.affected_rows() == 0) {
        service::common::fail(17004, "请先移除子分组和边缘节点", 409);
    }
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<EdgeNodeDto> EdgeService::detail(service::middleware::RequestContext& c, std::string_view id) {
    co_await requireNodeAccess(c, id, "read");
    auto query = nodeSelect(db(c));
    query.where(entities::EdgeNodeEntity::column<"id">("node").to_expr() == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid))
        .limit(1);
    auto nodes = co_await nodeRows(c, query);
    if (nodes.empty()) {
        service::common::fail(17001, "边缘节点不存在", 404);
    }
    EdgeNodeDto node = std::move(nodes.front());
    node.set<"interfaces">(co_await interfaces(c, id));
    const auto& capability = *node.get<"capability">();
    const bool supportsDhcpServer = capability.get<"networkConfig">().value_or(false) &&
        capability.get<"networkConfigVersion">().value_or(0) >= kDhcpServerNetworkConfigVersion;
    node.set<"networks">(co_await networks(c, id, supportsDhcpServer));
    node.set<"serialPorts">(co_await serialPorts(c, id));
    node.set<"tasks">(co_await tasks(c, id));
    co_return node;
}

ruvia::task<void> EdgeService::setEnrollment(service::middleware::RequestContext& c, std::string_view id, const EnrollmentBody& body) {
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
        const auto [key, eventId] = co_await db(c).in_transaction([&c, id, &status, &name](ruvia::db_transaction& transaction) -> ruvia::task<std::pair<std::string, std::string>> {
            auto updateBuilder = transaction.repository<entities::EdgeNodeEntity>().update_builder();
            updateBuilder.set(entities::EdgeNodeEntity::column<"enrollment_status">().set(status)).set(entities::EdgeNodeEntity::column<"name">().set(nullableText(name))).set(entities::EdgeNodeEntity::column<"approved_by">().set(ruvia::db_expr::value(c.userId).cast(ruvia::db_data_type::uuid))).set(entities::EdgeNodeEntity::column<"approved_at">().set_now()).set(entities::EdgeNodeEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).returning({ entities::EdgeNodeEntity::column<"imei">().select() });
            const auto imei = co_await updateBuilder.get_scalar<std::string>();
            if (!imei) {
                service::common::fail(17001, "边缘节点不存在", 404);
            }
            co_await service::auth::ResourceAcl::grantCreatorManage(
                transaction,
                c.worker_state<service::common::UuidV7State>(),
                c.userId,
                "edge_node",
                id
            );
            auto eventId = co_await service::common::stageEdgeSnapshot(c, transaction, id, c.userId);
            co_return std::pair{ service::message::edge::authKey(*imei), std::move(eventId) };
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
                (void)co_await service::common::queueEdgeSnapshot(c, eventId);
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

ruvia::task<void> EdgeService::removeEnrollment(service::middleware::RequestContext& c, std::string_view id) {
    auto queryBuilder = db(c).repository<entities::EdgeNodeEntity>().query_builder();
    queryBuilder.select({ entities::EdgeNodeEntity::column<"imei">().select(), entities::EdgeNodeEntity::column<"enrollment_status">().select() }).where(entities::EdgeNodeEntity::column<"id">() == id);
    const auto node = co_await queryBuilder.get_first();
    if (!node) {
        service::common::fail(17001, "边缘节点不存在", 404);
    }
    const auto& imei = node->get<"imei">();
    if (node->get<"enrollment_status">() != "pending") {
        service::common::fail(17008, "只能删除待处理的注册申请", 409);
    }

    co_await db(c).in_transaction([id](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        const auto removal = pendingEnrollmentRemoval(transaction, id);
        try {
            if (!co_await removal.get_scalar<std::string>()) {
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

ruvia::task<void> EdgeService::renameNode(service::middleware::RequestContext& c, std::string_view id, const NodeNameBody& body) {
    co_await requireNodeAccess(c, id, "write");
    const auto& nameValue = body.get<"name">();
    if (nameValue.view().empty()) {
        service::common::fail(17003, "节点名称不能为空", 400);
    }
    const std::string name(nameValue.view());
    const bool renamed = co_await db(c).in_transaction([id, &name](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
        auto currentBuilder = transaction.repository<entities::EdgeNodeEntity>().query_builder();
        currentBuilder.select({ entities::EdgeNodeEntity::column<"name">().select() }).where(entities::EdgeNodeEntity::column<"id">() == id).lock(ruvia::db_lock_options{});
        const auto current = co_await currentBuilder.get_first();
        if (!current) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        if (!current->is_null<"name">() && current->get<"name">() == name) {
            co_return false;
        }
        auto updateBuilder = transaction.repository<entities::EdgeNodeEntity>().update_builder();
        updateBuilder.set(entities::EdgeNodeEntity::column<"name">().set(name)).set(entities::EdgeNodeEntity::column<"updated_at">().set_now()).where(entities::EdgeNodeEntity::column<"id">() == id);
        if ((co_await updateBuilder.execute()).affected_rows() == 0) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        co_return true;
    });
    if (renamed) {
        co_await service::system::OutboxService::notifyCommitted(c);
    }
}

ruvia::task<void> EdgeService::setNodeGroup(service::middleware::RequestContext& c, std::string_view id, const NodeGroupBody& body) {
    co_await requireNodeAccess(c, id, "write");
    const auto& maybeGroup = body.get<"groupId">();
    if (!maybeGroup) {
        service::common::fail(17003, "节点分组参数不能为空", 400);
    }
    const std::string groupId(maybeGroup->view());
    if (!groupId.empty()) {
        auto groupBuilder = db(c).repository<entities::EdgeNodeGroupEntity>().query_builder();
        groupBuilder.where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()) == ruvia::db_expr::value(groupId).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"status">()) == ruvia::db_expr::value("enabled").cast({ .custom_name_ = "status_enum" })).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null());
        if (!co_await groupBuilder.get_exists()) {
            service::common::fail(17001, "边缘节点分组不存在或已停用", 404);
        }
    }
    auto updateBuilder = db(c).repository<entities::EdgeNodeEntity>().update_builder();
    updateBuilder.set(entities::EdgeNodeEntity::column<"group_id">().set(sql::nullableUuid(groupId))).set(entities::EdgeNodeEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
    if ((co_await updateBuilder.execute()).affected_rows() == 0) {
        service::common::fail(17001, "边缘节点不存在", 404);
    }
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<void> EdgeService::queueNetwork(service::middleware::RequestContext& c, std::string_view nodeId, const NetworkBody& body) {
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
            auto bridgeBuilder = db(c).repository<entities::EdgeNodeInterfaceEntity>().query_builder();
            bridgeBuilder
                .select({
                    entities::EdgeNodeInterfaceEntity::column<"name">().select(),
                    { "bridge_ports", ruvia::db_expr::coalesce({ ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"bridge_ports">()), ruvia::db_expr::value("[]").cast(Type::jsonb) }).cast(Type::text) },
                })
                .where(ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid))
                .and_where(ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"is_bridge">()).is_true());
            const auto bridgeRows = co_await bridgeBuilder.get_many();
            for (const auto& row : bridgeRows) {
                const auto& bridgeName = row.get<"name">();
                if (bridgeName.empty()) {
                    continue;
                }
                std::vector<std::string> members;
                if (const auto parsed = ruvia::parse_json<ruvia::model_array<ruvia::model_string>>(row.get<"bridge_ports">()); parsed.has_value()) {
                    for (const auto& entry : parsed.value()) {
                        members.emplace_back(entry.view());
                    }
                }
                bridgeMembers.emplace(bridgeName, std::move(members));
            }
        }
        auto existingBuilder = db(c).repository<entities::EdgeNodeNetworkEntity>().query_builder();
        existingBuilder
            .select({
                entities::EdgeNodeNetworkEntity::column<"name">().select(),
                entities::EdgeNodeNetworkEntity::column<"is_bridge">().select(),
                entities::EdgeNodeNetworkEntity::column<"device">().select(),
                { "bridge_ports", ruvia::db_expr::coalesce({ ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"bridge_ports">()), ruvia::db_expr::value("[]").cast(Type::jsonb) }).cast(Type::text) },
            })
            .where(ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid));
        const auto rows = co_await existingBuilder.get_many();
        for (const auto& row : rows) {
            const auto& logicalName = row.get<"name">();
            if (logicalName.empty() || logicalName == "loopback") {
                continue;
            }
            const bool isBridge = row.get<"is_bridge">();
            const auto& dev = row.get<"device">();
            std::vector<std::string> ports;
            if (isBridge) {
                if (const auto parsed = ruvia::parse_json<ruvia::model_array<ruvia::model_string>>(row.get<"bridge_ports">()); parsed.has_value()) {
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
    const auto taskId = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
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

ruvia::task<void> EdgeService::validateFirmwareTarget(service::middleware::RequestContext& c, std::string_view nodeId) {
    co_await requireNodeAccess(c, nodeId, "manage");
    co_await requireNodeCapability(c, nodeId, "firmwareUpdate", "远程刷写");
}

ruvia::task<bool> EdgeService::reuseFirmware(service::middleware::RequestContext& c, std::string_view nodeId, const FirmwareReuseBody& body) {
    co_await validateFirmwareTarget(c, nodeId);
    const auto hash = body.get<"sha256">().view();
    if (!ruvia::is_lower_hex(hash, 64)) {
        service::common::fail(17017, "固件摘要无效", 400);
    }
    const auto candidateId = co_await findReusableFirmwareOnDisk(c, hash, body.get<"sizeBytes">());
    if (candidateId.empty()) {
        co_return false;
    }
    const auto request = co_await db(c).in_transaction([&c, nodeId, &candidateId, &body](ruvia::db_transaction& transaction) -> ruvia::task<std::optional<module_pb::FirmwareUpdateRequest>> {
        co_await lockFirmwareStorage(transaction);
        if (!co_await firmwareRecordExists(transaction, candidateId)) {
            co_await transaction.rollback();
            co_return std::nullopt;
        }
        co_return co_await createFirmwareTask(c, transaction, nodeId, candidateId, body.get<"keepSettings">());
    });
    if (!request) {
        co_return false;
    }
    co_await service::system::OutboxService::notifyCommitted(c);
    co_await queueControl(c, nodeId, service::message::edge::NodeOperation::QueueFirmware, *request);
    co_return true;
}

ruvia::task<std::filesystem::path> EdgeService::prepareFirmwareUpload(service::middleware::RequestContext& c, std::string_view nodeId) {
    co_await validateFirmwareTarget(c, nodeId);
    const auto configured = c.worker_state<FirmwareStorageConfig>().directory;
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

ruvia::task<void> EdgeService::finishFirmwareUpload(
    service::middleware::RequestContext& c,
    std::string_view nodeId,
    const FirmwareUploadBody& body,
    const std::filesystem::path& uploadedPath,
    std::string_view hash,
    std::int64_t bytes
) {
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
    const auto reusableId = co_await findReusableFirmwareOnDisk(c, hash, bytes);
    const auto newStorageId = source.stem().string();
    const auto destination = directory / (newStorageId + ".bin");
    bool stored = false;
    std::exception_ptr failure;
    try {
        std::optional<module_pb::FirmwareUpdateRequest> request;
        if (!reusableId.empty()) {
            request = co_await db(c).in_transaction([&c, nodeId, &reusableId, &body](ruvia::db_transaction& transaction) -> ruvia::task<std::optional<module_pb::FirmwareUpdateRequest>> {
                co_await lockFirmwareStorage(transaction);
                if (!co_await firmwareRecordExists(transaction, reusableId)) {
                    co_await transaction.rollback();
                    co_return std::nullopt;
                }
                co_return co_await createFirmwareTask(c, transaction, nodeId, reusableId, body.get<"keepSettings">());
            });
        }
        if (!request) {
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
            request = co_await db(c).in_transaction([&c, nodeId, &body, &newStorageId, &destination, hash, bytes](ruvia::db_transaction& transaction) -> ruvia::task<module_pb::FirmwareUpdateRequest> {
                co_await lockFirmwareStorage(transaction);
                const auto fileName = std::filesystem::path(std::string(body.get<"fileName">().view())).filename().string();
                const auto storagePath = destination.string();
                const std::array<std::string_view, 7> queryColumns{ entities::EdgeFirmwareEntity::column_name<"id">(), entities::EdgeFirmwareEntity::column_name<"version">(), entities::EdgeFirmwareEntity::column_name<"file_name">(), entities::EdgeFirmwareEntity::column_name<"storage_path">(), entities::EdgeFirmwareEntity::column_name<"sha256">(), entities::EdgeFirmwareEntity::column_name<"size_bytes">(), entities::EdgeFirmwareEntity::column_name<"created_by">() };
                auto queryBuilder = transaction.repository<entities::EdgeFirmwareEntity>().insert_builder();
                ruvia::db_values_builder queryValues(queryColumns);
                queryValues.row({ ruvia::db_expr::value(newStorageId).cast(Type::uuid), ruvia::db_expr::value(""), ruvia::db_expr::value(fileName), ruvia::db_expr::value(storagePath), ruvia::db_expr::value(hash), ruvia::db_expr::value(bytes).cast(Type::big_int), ruvia::db_expr::value(c.userId).cast(Type::uuid) });
                queryBuilder.insert_from(queryColumns, queryValues.query());
                (void)co_await queryBuilder.execute();
                co_return co_await createFirmwareTask(c, transaction, nodeId, newStorageId, body.get<"keepSettings">());
            });
        }
        co_await service::system::OutboxService::notifyCommitted(c);
        stored = true;
        co_await queueControl(c, nodeId, service::message::edge::NodeOperation::QueueFirmware, *request);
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

ruvia::task<debug::EventResult> EdgeService::authenticateDebugConnection(debug::EventContext& c, const DebugAuthenticationBody& body) {
    const auto revision = c.identity.revision;
    const auto token = body.get<"token">().view();
    const auto& auth = debugAuth(c.connection);
    auto principal = co_await debugPrincipal(c.connection, auth.verifyUpgradedAccessToken(c.connection, token));
    if (c.stop.stop_requested() || c.identity.revision != revision) {
        throw debug::EventError(10002, "认证操作已取消或会话已变更");
    }
    c.identity.principal = std::move(principal);
    ++c.identity.revision;
    co_return debug::EventResult{ "null", {}, true };
}

ruvia::task<debug::EventResult> EdgeService::openSerial(debug::EventContext& c, const NodeSerialOpenInput& body) {
    if (c.resources.size() >= 8) {
        throw debug::EventError(17021, "当前连接的调试会话过多");
    }
    co_await requireNodeAccess(c, body.get<"id">().view(), "control");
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
        auto portBuilder = db(c).repository<entities::EdgeNodeSerialEntity>().query_builder();
        portBuilder.select({ entities::EdgeNodeSerialEntity::column<"available">().select() }).where(ruvia::db_expr::column(entities::EdgeNodeSerialEntity::column_name<"node_id">()) == ruvia::db_expr::value(session->node).cast(Type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeNodeSerialEntity::column_name<"path">()) == path);
        if (!(co_await portBuilder.get_scalar<bool>()).value_or(false)) {
            service::common::fail(17008, "节点串口不存在或不可用", 409);
        }
        const auto result = co_await serialOperation(c, session->node, session->id, session->connection, "serial-open", [&path](service::message::serial_debug::Request& request) {
            request.set<"path">(path);
        });
        const auto parsed = [&result] {
            try {
                return std::move(ruvia::parse_json<service::message::serial_debug::OpenReply>(result)).value();
            } catch (const std::invalid_argument&) {
                service::common::fail(17029, "串口会话响应无效", 502);
            }
        }();
        if (parsed.get<"id">().view() != session->id) {
            service::common::fail(17029, "串口会话响应无效", 502);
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

ruvia::task<debug::EventResult> EdgeService::sendSerialCommand(debug::EventContext& c, const NodeSerialCommandInput& body) {
    const auto payload = std::move(ruvia::json_value::parse(c.request.data)).value();
    const auto command = payload.get<ruvia::json_value>("command").take_value();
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

ruvia::task<debug::EventResult> EdgeService::serialEvents(debug::EventContext& c, const NodeSerialSessionInput& body) {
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
    const auto parsed = [&result] {
        try {
            return std::move(ruvia::parse_json<service::message::serial_debug::EventsReply>(result)).value();
        } catch (const std::invalid_argument&) {
            service::common::fail(17029, "串口事件响应无效", 502);
        }
    }();
    if (parsed.get<"cursor">() < cursor) {
        service::common::fail(17029, "串口事件响应无效", 502);
    }
    cursor = parsed.get<"cursor">();
    co_return debug::EventResult{ result, service::message::serial_debug::eventTopic(c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, session->node, session->id), false, session->lifetime.token() };
}

ruvia::task<debug::EventResult> EdgeService::closeSerial(debug::EventContext& c, const NodeSerialSessionInput& body) {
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

ruvia::task<debug::EventResult> EdgeService::openTerminal(debug::EventContext& c, const TerminalOpenInput& body) {
    if (c.resources.size() >= 8) {
        throw debug::EventError(17018, "当前连接的调试会话过多");
    }
    co_await requireNodeAccess(c, body.get<"id">().view(), "control");
    const auto session = std::make_shared<debug::TerminalSession>(service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()), c.userId, std::string(body.get<"id">().view()), c.identity.connectionId, static_cast<unsigned>(body.get<"columns">()), static_cast<unsigned>(body.get<"rows">()));
    const auto key = "terminal:" + session->id;
    c.resources.emplace(key, session);
    c.bindLifetime(session->lifetime);
    std::exception_ptr failure;
    try {
        auto queryBuilder = db(c).repository<entities::EdgeNodeEntity>().query_builder();
        queryBuilder.select({ entities::EdgeNodeEntity::column<"enrollment_status">().select(), { "capability", booleanText(ruvia::pg_expr::json_get_text(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"capability">()), "terminal")) } }).where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(session->node).cast(Type::uuid));
        const auto node = co_await queryBuilder.get_first<entities::NodeCapability>();
        if (!node) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        if (node->get<"enrollment_status">() != "approved" || !node->get<"capability">()) {
            service::common::fail(17022, "节点未检测到 ttyd", 409);
        }
        if (!co_await redis(c).get(service::message::edge::sessionKey(session->node))) {
            service::common::fail(17019, "节点当前离线", 409);
        }
        const auto reply = co_await terminalOperation(c, session->node, session->id, session->connection, "terminal-open", [&session](service::message::terminal::Request& request) {
            request.set<"columns">(session->columns).set<"rows">(session->rows);
        });
        const auto parsed = [&reply] {
            try {
                return std::move(ruvia::parse_json<service::message::terminal::OpenReply>(reply)).value();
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

ruvia::task<debug::EventResult> EdgeService::terminalEvents(debug::EventContext& c, const TerminalSessionInput& body) {
    const auto session = terminalSession(c, body);
    if (!c.state.has_value()) {
        if (!session->outputSubscription.expired()) {
            throw debug::EventError(kTerminalConflictErrorCode, "终端已有输出订阅");
        }
        const auto subscription = std::make_shared<std::string>(c.request.id);
        session->outputSubscription = subscription;
        c.state = debug::TerminalOutputCursor{ subscription };
    }
    auto& cursor = std::any_cast<debug::TerminalOutputCursor&>(c.state);
    const auto reply = co_await terminalOperation(c, session->node, session->id, session->connection, "terminal-events", [&cursor](service::message::terminal::Request& request) {
        request.set<"after">(cursor.sequence).set<"ready">(cursor.ready).set<"closed">(cursor.closed);
    });
    const auto parsed = [&reply] {
        try {
            return std::move(ruvia::parse_json<service::message::terminal::EventsReply>(reply)).value();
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
            cursor.sequence = std::max(cursor.sequence, *event.get<"sequence">());
        }
    }
    co_return debug::EventResult{ reply, service::message::terminal::terminalEventTopic(c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, session->node, session->id), false, session->lifetime.token(), parsed.get<"more">(), true };
}

ruvia::task<debug::EventResult> EdgeService::writeTerminal(debug::EventContext& c, const TerminalWriteInput& body) {
    const auto session = terminalSession(c, body);
    if (session->writing) {
        throw debug::EventError(kTerminalConflictErrorCode, "上一笔终端输入尚未确认");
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

ruvia::task<debug::EventResult> EdgeService::resizeTerminal(debug::EventContext& c, const TerminalResizeInput& body) {
    const auto session = terminalSession(c, body);
    session->columns = static_cast<unsigned>(body.get<"columns">());
    session->rows = static_cast<unsigned>(body.get<"rows">());
    (void)co_await terminalOperation(c, session->node, session->id, session->connection, "terminal-resize", [&session](service::message::terminal::Request& request) {
        request.set<"columns">(session->columns).set<"rows">(session->rows);
    });
    co_return debug::EventResult{};
}

ruvia::task<debug::EventResult> EdgeService::keepTerminalAlive(debug::EventContext& c, const TerminalSessionInput& body) {
    const auto session = terminalSession(c, body);
    (void)co_await terminalOperation(c, session->node, session->id, session->connection, "terminal-keepalive", [&session](service::message::terminal::Request& request) {
        request.set<"columns">(session->columns).set<"rows">(session->rows);
    });
    co_return debug::EventResult{};
}

ruvia::task<debug::EventResult> EdgeService::acknowledgeTerminalOutput(debug::EventContext& c, const TerminalAckInput& body) {
    const auto session = terminalSession(c, body);
    (void)co_await terminalOperation(c, session->node, session->id, session->connection, "terminal-output-ack", [&body](service::message::terminal::Request& request) {
        request.set<"sequence">(body.get<"sequence">());
    });
    co_return debug::EventResult{};
}

ruvia::task<debug::EventResult> EdgeService::closeTerminal(debug::EventContext& c, const TerminalSessionInput& body) {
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

std::int64_t EdgeService::resolveLogsLimit(const LogsQuery& query) noexcept {
    return query.optional<"limit">().value_or(kDefaultLogsLimit);
}

ruvia::task<LogsDto> EdgeService::logSnapshot(service::middleware::RequestContext& c, std::string_view nodeId, const LogsQuery& query) {
    co_await requireNodeAccess(c, nodeId, "read");
    co_await requireNodeCapability(c, nodeId, "logs", "节点日志");
    LogsDto output{};
    ruvia::model_boxed_array<LogLineDto> lines{};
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
            lines.emplace_back().set<"time">(service::common::utcTimestampFromMilliseconds(line.time_ms())).set<"level">(line.level()).set<"source">(line.source()).set<"message">(line.message()).set<"detail">(line.detail());
        }
    }
    output.set<"lines">(std::move(lines));
    co_return output;
}

ruvia::task<LogsDto> EdgeService::logs(service::middleware::RequestContext& c, std::string_view nodeId, const LogsQuery& query) {
    co_await requireNodeAccess(c, nodeId, "read");
    co_await requireNodeCapability(c, nodeId, "logs", "节点日志");
    const auto session = co_await redis(c).get(service::message::edge::sessionKey(nodeId));
    if (!session) {
        service::common::fail(17019, "节点当前离线", 409);
    }

    const auto requestId = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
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
    const auto payload = co_await requestNodeResult(c, nodeId, service::message::edge::NodeOperation::RequestLogs, request, service::message::edge::logResultKey(c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, requestId));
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
    ruvia::model_boxed_array<LogLineDto> lines{};
    for (const auto& line : result.lines()) {
        auto& item = lines.emplace_back();
        item.set<"time">(service::common::utcTimestampFromMilliseconds(line.time_ms()))
            .set<"level">(line.level())
            .set<"source">(line.source())
            .set<"message">(line.message())
            .set<"detail">(line.detail());
    }
    output.set<"lines">(std::move(lines));
    co_return output;
}

ruvia::task<ModbusGatewayBody> EdgeService::modbusGateway(service::middleware::RequestContext& c, std::string_view nodeId, const ModbusGatewayBody* settings) {
    co_await requireNodeAccess(c, nodeId, settings ? "write" : "read");
    module_pb::ModbusGatewayRequest request;
    if (settings) {
        const auto& name = settings->get<"interfaceName">();
        if (!isUciSectionName(name)) {
            service::common::fail(17003, "请选择有效的 OpenWrt 逻辑接口", 400);
        }
        const auto unitId = settings->get<"unitId">();
        if (unitId < 1 || unitId > 247) {
            service::common::fail(17003, "从站 ID 必须在 1 - 247 之间", 400);
        }
        request.mutable_settings()->set_enabled(settings->get<"enabled">());
        request.mutable_settings()->set_port(static_cast<std::uint32_t>(settings->get<"port">()));
        request.mutable_settings()->set_interface_name(name.view().data(), name.view().size());
        request.mutable_settings()->set_unit_id(static_cast<std::uint32_t>(unitId));
    }
    const auto result = co_await requestGateway(c, nodeId, request);
    ModbusGatewayBody output{};
    output.set<"enabled">(result.settings().enabled());
    output.set<"port">(static_cast<std::int64_t>(result.settings().port()));
    output.set<"interfaceName">(result.settings().interface_name());
    output.set<"unitId">(static_cast<std::int64_t>(result.settings().unit_id()));
    co_return output;
}

ruvia::task<void> EdgeService::reorderModbusGateway(service::middleware::RequestContext& c, std::string_view nodeId, const ModbusGatewayOrderBody& body) {
    co_await requireNodeAccess(c, nodeId, "write");
    co_await requireNodeCapability(c, nodeId, "modbusGatewayOrder", "Modbus 网关拖拽排序（请升级节点固件）");
    std::uint8_t digest[32]{};
    if (ruvia::decode_hex(body.get<"expectedDigest">().view(), std::as_writable_bytes(std::span(digest))) != sizeof(digest)) {
        service::common::fail(17020, "映射版本无效", 400);
    }
    std::string addresses;
    std::set<std::int64_t> unique;
    for (const auto& item : body.get<"addresses">()) {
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

ruvia::task<ModbusGatewayPointsDto> EdgeService::modbusGatewayPoints(service::middleware::RequestContext& c, std::string_view nodeId, const ModbusGatewayPointsQuery& query) {
    co_await requireNodeAccess(c, nodeId, "read");
    const auto page = query.get<"page">();
    const auto pageSize = query.get<"pageSize">();
    module_pb::ModbusGatewayRequest request;
    request.set_include_points(true);
    request.set_offset(static_cast<std::uint32_t>((page - 1) * pageSize));
    request.set_limit(static_cast<std::uint32_t>(pageSize));
    const auto result = co_await requestGateway(c, nodeId, request);
    if (result.offset() != request.offset() || result.points_size() > pageSize) {
        service::common::fail(17026, "节点映射表分页回包无效", 502);
    }
    ModbusGatewayPointsDto output{};
    ruvia::model_boxed_array<ModbusGatewayPointDto> rows{};
    for (const auto& point : result.points()) {
        if (point.device_id().size() != 16) {
            service::common::fail(17026, "节点映射表设备身份无效", 502);
        }
        auto& row = rows.emplace_back();
        row.set<"deviceId">(service::common::uuidText(point.device_id()));
        row.set<"elementId">(point.element_id());
        row.set<"name">(point.name());
        row.set<"unit">(point.unit());
        row.set<"deviceName">(point.device_name());
        row.set<"sourceProtocol">(point.source_protocol());
        row.set<"sourceType">(point.source_type());
        row.set<"hasMapping">(point.has_mapping());
        row.set<"state">(point.state());
        row.set<"value">(point.value());
        row.set<"byteOrder">(point.byte_order());
        row.set<"writable">(point.writable());
        row.set<"sourceAddress">(point.source_address());
        row.set<"registerType">(point.register_type());
        row.set<"valueAddress">(static_cast<std::int64_t>(point.value_address()));
        row.set<"valueWords">(static_cast<std::int64_t>(point.value_words()));
        row.set<"address">(static_cast<std::int64_t>(point.address()));
        row.set<"words">(static_cast<std::int64_t>(point.words()));
        row.set<"valueType">(static_cast<std::int64_t>(point.value_type()));
        row.set<"quality">(static_cast<std::int64_t>(point.quality()));
        row.set<"observedAtMs">(static_cast<std::int64_t>(point.observed_at_ms()));
    }
    output.set<"list">(std::move(rows));
    output.set<"total">(static_cast<std::int64_t>(result.total()));
    output.set<"page">(page);
    output.set<"pageSize">(pageSize);
    output.set<"mappingDigest">(ruvia::encode_lower_hex(result.mapping_digest()));
    output.set<"orderSupported">(result.order_supported());
    co_return output;
}

ruvia::task<void> EdgeService::setLogLevel(service::middleware::RequestContext& c, std::string_view nodeId, const LogLevelBody& body) {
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
    const auto requestId = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
    module_pb::LogLevelRequest request;
    std::uint8_t bytes[16]{};
    if (!service::common::uuidBytes(requestId, bytes)) {
        service::common::fail(17025, "日志请求 ID 无效", 500);
    }
    request.set_request_id(binary(bytes, sizeof(bytes)));
    request.set_level(level);
    const auto payload = co_await requestNodeResult(c, nodeId, service::message::edge::NodeOperation::SetLogLevel, request, service::message::edge::logLevelResultKey(c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, requestId));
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
    auto updateBuilder = db(c).repository<entities::EdgeNodeEntity>().update_builder();
    updateBuilder.set(entities::EdgeNodeEntity::column<"status">().set(withLevel)).set(entities::EdgeNodeEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid));
    if ((co_await updateBuilder.execute()).affected_rows() > 0) {
        co_await service::system::OutboxService::notifyCommitted(c);
    }
}

// ===== DebugConnection =====

DebugConnection::DebugConnection(ruvia::upgraded_context& context, ruvia::websocket& socket, const debug::EventRegistry<debug::EventContext>& registry)
    : context_(context), socket_(socket), writeFinished_(context.worker()), authWake_(context.worker()), tasks_(context.worker()), stop_({ context.stop_token(), tasks_.token() }),
      registry_(registry),
      identity_{ service::utils::nextUuid(context.worker_state<service::common::UuidV7State>()) } {}

ruvia::task<void> DebugConnection::run() {
    // Authorization loss fails closed; watch the Worker's static auth channel.
    const auto hub = context_.worker_state<std::shared_ptr<service::common::LivePort>>();
    if (!hub) {
        throw std::runtime_error("edge debug authorization watcher requires the Worker live port");
    }
    const auto& scope = context_.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels;
    const auto revokeTopic = service::message::live::authRevokeChannel(scope);
    service::utils::WorkerWake authConfirm(context_.worker());
    const auto authWatcher = hub->watch(
        { service::message::live::channel(scope, service::message::live::topic::kAuth), revokeTopic },
        [this, &revokeTopic](std::string_view channel, std::string_view payload) {
            if (channel == revokeTopic) {
                const auto event = service::message::live::decodeAuthRevoke(payload);
                auto& principal = identity_.principal;
                if (!event.matches(principal.userId, principal.sessionId)) {
                    return;
                }
                if (event.kind != "user") {
                    principal.state = service::middleware::AccessTokenState::invalid;
                }
            }
            authWake_.notify();
        },
        [this, &authConfirm](bool) {
            authConfirm.notify();
            authWake_.notify();
        }
    );
    while (!authWatcher->confirmed()) {
        if (stop_.token().stop_requested()) {
            co_return;
        }
        const auto status = co_await authConfirm.wait({ .stop_token_ = stop_.token() });
        if (status != ruvia::wait_status::value) {
            co_return;
        }
    }
    bool malformed = false;
    try {
        tasks_.spawn(watchResourceAuthorization(authConfirm, *authWatcher));
        while (!closing_) {
            auto frame = co_await socket_.read();
            if (!frame || closing_) {
                break;
            }
            if (!frame->is_text()) {
                malformed = true;
                break;
            }
            co_await accept(debug::Request::parse(frame->text()));
        }
    } catch (const std::exception& error) {
        LOG_DEBUG << "edge debug connection closed after invalid frame: " << error.what();
        malformed = true;
    }
    co_await close({ .code_ = malformed ? ruvia::websocket_close_code(1002) : ruvia::websocket_close_status::normal_closure, .reason_ = "debug session ended" });
    try {
        co_await tasks_.join();
    } catch (const std::exception& error) {
        LOG_WARN << "edge debug connection task failed: " << error.what();
    }
    operations_.clear();
    co_await closeResources({});
}

ruvia::task<void> DebugConnection::close(ruvia::websocket_close_options options) {
    if (std::exchange(closing_, true)) {
        co_return;
    }
    for (auto& [id, operation] : operations_) {
        operation->stop.request_stop();
    }
    tasks_.request_stop();
    while (writing_) {
        co_await writeFinished_.wait();
    }
    try {
        co_await socket_.close(options);
    } catch (const std::exception& error) {
        LOG_DEBUG << "edge debug connection close handshake failed: " << error.what();
        socket_.abort();
    }
}

ruvia::task<void> DebugConnection::reply(std::string_view id, std::string_view data, ruvia::stop_token stop, bool error) {
    // Reauthentication can cancel a queued reply. Never interrupt a partial
    // frame: Ruvia shares one write lane between replies and the close handshake.
    while (writing_ && !closing_ && !stop.stop_requested()) {
        co_await writeFinished_.wait();
    }
    if (closing_ || stop.stop_requested()) {
        co_return;
    }
    auto wire = "{\"id\":" + service::utils::jsonQuoted(id);
    wire += error ? ",\"error\":" : ",\"data\":";
    wire.append(data).push_back('}');
    writing_ = true;
    try {
        co_await socket_.text(std::move(wire));
    } catch (...) {
        writing_ = false;
        writeFinished_.notify();
        throw;
    }
    writing_ = false;
    writeFinished_.notify();
}

ruvia::task<void> DebugConnection::reject(std::string_view id, std::int64_t code, std::string_view message, ruvia::stop_token stop) {
    const auto data = "{\"code\":" + std::to_string(code) + ",\"message\":" + service::utils::jsonQuoted(message) + "}";
    co_await reply(id, data, std::move(stop), true);
}

ruvia::task<void> DebugConnection::accept(debug::Request request) {
    if (seen_.size() >= 100000) {
        co_await reject(request.id, 10002, "当前会话请求数量已达上限，请重新连接");
        co_return;
    }
    if (!seen_.insert(request.id).second) {
        co_await reject(request.id, 10002, "每次请求必须使用新的 UUID");
        co_return;
    }
    if (request.event == "subscription.cancel") {
        const auto data = std::move(ruvia::json_value::parse(request.data)).value();
        const auto target = data.get<ruvia::model_string>("subscriptionId").take_value();
        if (!target || !ruvia::uuid::try_parse(target->view())) {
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
            (void)co_await operation->completion.wait({ .stop_token_ = tasks_.token() });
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

ruvia::task<void> DebugConnection::execute(std::shared_ptr<debug::Operation> operation) {
    // Handle options replace, not accumulate, tokens: keep the connection's
    // cancellation on every handle this operation derives from context_.
    const ruvia::stop_group operationStop({ operation->stop.token(), stop_.token() });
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
            if (identity_.principal.sessionId.empty()) {
                throw debug::EventError(11004, "未登录");
            }
            const auto document = std::move(ruvia::json_value::parse(request.data)).value();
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
        const auto topic = subscription ? subscriptionTopic(context_.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, request) : std::string{};
        service::utils::WorkerWake topicWake(context_.worker());
        service::utils::WorkerWake confirmWake(context_.worker());
        bool topicLost = false;
        std::shared_ptr<service::common::LivePort::Watcher> watcher;
        if (subscription) {
            const auto hub = context_.worker_state<std::shared_ptr<service::common::LivePort>>();
            if (!hub) {
                throw std::runtime_error("edge debug subscription requires the Worker live port");
            }
            watcher = hub->watch(
                std::vector<std::string>{ topic },
                [&topicWake](std::string_view, std::string_view) {
                    topicWake.notify();
                },
                [&topicWake, &confirmWake, &topicLost](bool ready) {
                    if (!ready) {
                        topicLost = true;
                    }
                    confirmWake.notify();
                    topicWake.notify();
                }
            );
        }
        bool reconnect = false;
        do {
            reconnect = false;
            if (subscription) {
                while (!watcher->confirmed() && !stop.stop_requested()) {
                    const auto status = co_await confirmWake.wait({ .stop_token_ = stop });
                    if (status != ruvia::wait_status::value) {
                        break;
                    }
                }
                if (stop.stop_requested()) {
                    break;
                }
                topicLost = false;
            }
            do {
                const auto revision = identity_.revision;
                debug::EventContext event(context_, identity_, request, stop, resources_, operation->state);
                const auto policy = registry_.policy(request.event);
                if (policy.authenticated) {
                    if (identity_.principal.sessionId.empty()) {
                        throw debug::EventError(11004, "未登录");
                    }
                    event.userId = (co_await debugPrincipal(context_, identity_.principal)).userId;
                    if (!policy.permission.empty()) {
                        co_await service::middleware::authPort(event).requirePermission(event, event.userId, policy.permission);
                    }
                    if (stop.stop_requested() || identity_.revision != revision) {
                        break;
                    }
                    requireDebugPrincipal(identity_.principal);
                }
                const auto previousSession = policy.authenticated ? std::string{} : identity_.principal.sessionId;
                auto result = co_await registry_.invoke(event);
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
                    // Refresh can retain resources, a different login cannot
                    // inherit them even when the user id is unchanged.
                    const auto& principal = identity_.principal;
                    co_await closeResources(previousSession == principal.sessionId ? std::string_view(principal.userId) : std::string_view{});
                    authWake_.notify();
                }
                if (first || result.incremental || previous != result.data) {
                    if (policy.authenticated) {
                        requireDebugPrincipal(identity_.principal);
                    }
                    co_await reply(request.id, result.data, stop);
                }
                first = false;
                previous = std::move(result.data);
                if (!subscription || result.topic.empty()) {
                    break;
                }
                if (result.topic != topic) {
                    throw std::logic_error("edge debug subscription topic changed");
                }
                if (result.more) {
                    continue;
                }
                if (topicLost || !watcher->confirmed()) {
                    reconnect = true;
                    break;
                }
                const auto status = co_await topicWake.wait({ .stop_token_ = stop });
                if (status != ruvia::wait_status::value) {
                    break;
                }
                if (topicLost || !watcher->confirmed()) {
                    LOG_DEBUG << "edge debug subscription reconnecting";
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
    } catch (const service::common::HttpError& error) {
        const auto info = error.view();
        code = service::common::errorCode(info.code(), info.status().value());
        message = info.message();
    } catch (const std::exception& error) {
        LOG_WARN << "edge debug event " << request.event << " failed: " << error.what();
        code = 10004;
        message = "操作失败";
    }
    if (code && !stop.stop_requested() && !closing_) {
        try {
            co_await reject(request.id, code, message, stop);
        } catch (const std::exception& error) {
            LOG_DEBUG << "edge debug rejection was not delivered: " << error.what();
        }
    }
    operations_.erase(request.id);
    operation->completion.close();
}

std::string DebugConnection::subscriptionTopic(const service::message::RedisChannelScope& scope, const debug::Request& request) {
    if (request.event != "edge.terminal.events.subscribe" && request.event != "edge.serial.events.subscribe") {
        throw debug::EventError(10003, "未知调试订阅");
    }
    const auto document = std::move(ruvia::json_value::parse(request.data)).value();
    const auto body = document.get<TerminalSessionInput>();
    if (!body || !ruvia::uuid::try_parse(body->get<"id">().view()) || !ruvia::uuid::try_parse(body->get<"sessionId">().view())) {
        throw debug::EventError(10001, "调试订阅参数无效");
    }
    const auto node = body->get<"id">().view(), id = body->get<"sessionId">().view();
    if (request.event == "edge.terminal.events.subscribe") {
        return service::message::terminal::terminalEventTopic(scope, node, id);
    }
    if (request.event == "edge.serial.events.subscribe") {
        return service::message::serial_debug::eventTopic(scope, node, id);
    }
    throw debug::EventError(10003, "未知调试订阅");
}

ruvia::task<void> DebugConnection::closeResources(std::string_view retainedOwner) {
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

ruvia::task<void> DebugConnection::watchResourceAuthorization(
    service::utils::WorkerWake& confirmWake,
    const service::common::LivePort::Watcher& watcher
) {
    const auto stop = tasks_.token();
    try {
        while (!stop.stop_requested()) {
            if (!watcher.confirmed()) {
                const ruvia::operation_deadline reconnectDeadline{ std::chrono::seconds(5) };
                while (!watcher.confirmed() && !stop.stop_requested() && !reconnectDeadline.expired()) {
                    const auto status = co_await confirmWake.wait({ .timeout_ = reconnectDeadline.timeout(), .stop_token_ = stop });
                    if (status != ruvia::wait_status::value) {
                        break;
                    }
                }
                if (!watcher.confirmed()) {
                    break;
                }
            } else {
                ruvia::operation_options options{ .stop_token_ = stop };
                auto& principal = identity_.principal;
                if (principal.state == service::middleware::AccessTokenState::valid && principal.expiresAt) {
                    options.timeout_ = ruvia::operation_timeout::try_from_value(*principal.expiresAt - std::chrono::system_clock::now());
                    if (!options.timeout_) {
                        principal.state = service::middleware::AccessTokenState::expired;
                        co_await closeResources({});
                        continue;
                    }
                }
                const auto status = co_await authWake_.wait(std::move(options));
                if (status == ruvia::wait_status::timed_out) {
                    continue;
                }
                if (status != ruvia::wait_status::value || stop.stop_requested()) {
                    break;
                }
                if (!watcher.confirmed()) {
                    continue;
                }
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
                event.userId = (co_await debugPrincipal(context_, identity_.principal)).userId;
                if (identity_.revision != revision || stop.stop_requested()) {
                    continue;
                }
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
        co_await close({ .code_ = ruvia::websocket_close_status::internal_error, .reason_ = "authorization subscription ended" });
    }
}

} // namespace service::edge_node
