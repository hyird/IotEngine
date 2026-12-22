#include <array>
#include <cstdint>
#include <edge.pb.h>
#include <exception>
#include <filesystem>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include "service/common/edge/edge.port.h"
#include "service/modules/edge_node/edge_node.service.h"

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
#include <ruvia/blocking_pool.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/edge/edge.message.h"
#include "service/common/types/uuid.h"
#include "service/modules/edge_node/access/access.service.h"
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/edge_node/operations/operations.service.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/utils/log.h"
#include "service/utils/uuid.h"

namespace service::edge_node {

namespace module_pb = ::iot::edge::v1;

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

ruvia::task<std::optional<module_pb::FirmwareUpdateRequest>> createReusableFirmwareTask(
    service::middleware::RequestContext& c,
    ruvia::db_transaction& transaction,
    std::string_view nodeId,
    std::string_view firmwareId,
    bool keepSettings
) {
    co_await lockFirmwareStorage(transaction);
    ruvia::db_find_options options;
    options.where_ = ruvia::db_expr::column(entities::EdgeFirmwareEntity::column_name<"id">()) == ruvia::db_expr::value(firmwareId).cast(Type::uuid);
    if (!co_await transaction.repository<entities::EdgeFirmwareEntity>().exists(options)) {
        co_await transaction.rollback();
        co_return std::nullopt;
    }
    co_return co_await createFirmwareTask(c, transaction, nodeId, firmwareId, keepSettings);
}

} // namespace

ruvia::task<void> EdgeService::scheduleFirmwareCleanup(service::middleware::RequestContext& c, std::string_view stage) {
    try {
        co_await service::common::requirePort<service::common::EdgeControlPort>(c, "Edge control port is not registered")
            .scheduleFirmwareCleanup(service::common::connectionContext(c));
    } catch (const std::exception& error) {
        // 回收由下一次固件事件或进程重启时重算；调度失败不改变已完成的业务结果。
        LOG_WARN << "edge firmware cleanup schedule failed: stage=" << stage << " error=" << error.what();
    }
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
    const auto request = co_await db(c).in_transaction([&c, nodeId, &candidateId, &body](ruvia::db_transaction& transaction) {
        return createReusableFirmwareTask(c, transaction, nodeId, candidateId, body.get<"keepSettings">());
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
            request = co_await db(c).in_transaction([&c, nodeId, &reusableId, &body](ruvia::db_transaction& transaction) {
                return createReusableFirmwareTask(c, transaction, nodeId, reusableId, body.get<"keepSettings">());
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

} // namespace service::edge_node
