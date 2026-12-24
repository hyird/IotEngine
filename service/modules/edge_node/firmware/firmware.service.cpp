#include "service/modules/edge_node/firmware/firmware.service.h"

#include <algorithm>
#include <array>
#include <chrono>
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

#include <ruvia/binary_text_encoding.h>
#include <ruvia/blocking_pool.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/streaming.h>
#include <ruvia/worker_timer.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/edge/edge.message.h"
#include "service/common/edge/operations.port.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/middleware/auth.h"
#include "service/modules/edge_node/access/access.service.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/edge_node/firmware/firmware.upload.h"
#include "service/modules/edge_node/operations/operations.service.h"

namespace service::edge_node {

namespace module_pb = ::iot::edge::v1;

namespace {

using Type = ruvia::db_data_type;

RUVIA_MODEL(FirmwareTaskRequest, RUVIA_REQUIRED_FIELD(firmware_id, ruvia::model_string));

ruvia::task<module_pb::FirmwareUpdateRequest> createFirmwareTask(
    service::middleware::RequestContext& c,
    ruvia::db_transaction& transaction,
    std::string_view nodeId,
    std::string_view firmwareId,
    bool keepSettings
) {
    auto queryBuilder = transaction.repository<entities::EdgeFirmwareEntity>().query_builder("firmware");
    queryBuilder.select({ entities::EdgeFirmwareEntity::column<"sha256">("firmware").select(), entities::EdgeFirmwareEntity::column<"size_bytes">("firmware").select() }).join<entities::EdgeNodeEntity>(ruvia::db_join_type::inner, "node", entities::EdgeNodeEntity::column<"id">("node").to_expr() == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid)).where(entities::EdgeFirmwareEntity::column<"id">("firmware").to_expr() == ruvia::db_expr::value(firmwareId).cast(ruvia::db_data_type::uuid));
    const auto firmware = co_await queryBuilder.get_first();
    if (!firmware) {
        service::common::fail(17001, "固件不存在", 404);
    }
    const auto taskId = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    module_pb::FirmwareUpdateRequest request;
    std::uint8_t bytes[32]{};
    if (!service::common::uuidBytes(taskId, std::span(bytes).first<16>())) {
        service::common::fail(17010, "固件请求 ID 无效", 500);
    }
    const auto requestId = EdgeOperationService::binary(bytes, 16);
    if (ruvia::decode_hex(firmware->get<"sha256">(), std::as_writable_bytes(std::span(bytes))) != sizeof(bytes)) {
        service::common::fail(17010, "固件摘要无效", 500);
    }
    const auto size = firmware->get<"size_bytes">();
    if (size <= 0) {
        service::common::fail(17010, "固件请求元数据无效", 500);
    }
    request.set_request_id(requestId);
    request.set_download_url("");
    request.set_sha256(EdgeOperationService::binary(bytes, 32));
    request.set_size_bytes(static_cast<std::uint64_t>(size));
    request.set_keep_settings(keepSettings);
    FirmwareTaskRequest metadata;
    metadata.set<"firmware_id">(firmwareId);
    entities::EdgeTaskEntity task;
    task.set<"id">(taskId).set<"node_id">(nodeId).set<"task_type">("firmware").set<"request">(ruvia::to_json(metadata)).set<"created_by">(c.userId);
    (void)co_await transaction.repository<entities::EdgeTaskEntity>().insert(task);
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

ruvia::task<void> validateFirmwareTarget(service::middleware::RequestContext& c, std::string_view nodeId) {
    co_await EdgeAccessService::requireNodeAccess(c, nodeId, "manage");
    co_await EdgeAccessService::requireNodeCapability(c, nodeId, "firmwareUpdate", "远程刷写");
}

ruvia::task<std::filesystem::path> prepareFirmwareUpload(service::middleware::RequestContext& c, std::string_view nodeId) {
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

ruvia::task<void> finishFirmwareUpload(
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
        stored = true;
        common::changed(c, message::live::topic::kEdge, nodeId);
        co_await EdgeOperationService::queueControl(c, nodeId, service::message::edge::NodeOperation::QueueFirmware, *request);
    } catch (...) {
        failure = std::current_exception();
    }
    // 新文件落盘或固件任务提交后，回收截止时间可能变化；无论本次上传成败都通知重算。
    if (stored) {
        FirmwareService::scheduleFirmwareCleanup(c, "firmware-upload");
    }
    if (failure) {
        std::rethrow_exception(failure);
    }
}

} // namespace

ruvia::task<std::size_t> FirmwareService::recoverUploads(ruvia::worker_ref worker, std::filesystem::path directory, ruvia::stop_token stop) {
    // 目录锁只在其他上传正在创建文件时短暂占用。未取得锁不算完成恢复。
    do {
        const auto removed = (co_await ruvia::run_blocking_joined(worker, [&directory] {
                                 return FirmwareUpload::recoverAbandoned(directory);
                             },
                                                                  { .stop_token_ = stop }))
                                 .take_value();
        if (removed) {
            co_return *removed;
        }
    } while (co_await ruvia::sleep_for(worker, std::chrono::milliseconds(200), stop) == ruvia::sleep_status::elapsed);
    throw std::runtime_error("firmware upload recovery interrupted");
}

void FirmwareService::scheduleFirmwareCleanup(service::middleware::RequestContext& c, std::string_view stage) {
    try {
        service::common::requirePort<service::common::EdgeFirmwarePort>(c, "Edge firmware port is not registered").scheduleFirmwareCleanup();
    } catch (const std::exception& error) {
        // 回收由下一次固件事件或进程重启时重算；调度失败不改变已完成的业务结果。
        LOG_WARN << "edge firmware cleanup schedule failed: stage=" << stage << " error=" << error.what();
    }
}

ruvia::task<bool> FirmwareService::reuseFirmware(service::middleware::RequestContext& c, std::string_view nodeId, const FirmwareReuseBody& body) {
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
    common::changed(c, message::live::topic::kEdge, nodeId);
    co_await EdgeOperationService::queueControl(c, nodeId, service::message::edge::NodeOperation::QueueFirmware, *request);
    co_return true;
}

ruvia::task<void> FirmwareService::uploadFirmware(service::middleware::RequestContext& c, std::string_view nodeId, const FirmwareUploadBody& configuration) {
    auto& reader = c.connection().body_stream();
    const auto directory = co_await prepareFirmwareUpload(c, nodeId);
    const auto uploadId = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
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
        (void)service::middleware::requireAuth(c.connection());
        co_await service::middleware::authPort(c).requirePermission(c, c.userId, "iot:edge:firmware");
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

} // namespace service::edge_node
