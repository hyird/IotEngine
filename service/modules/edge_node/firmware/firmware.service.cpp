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
#include "service/common/types/uuid.h"
#include "service/entities/edge_node.entity.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/middleware/auth.h"
#include "service/modules/edge_node/access/access.service.h"
#include "service/modules/edge_node/firmware/firmware.upload.h"
#include "service/modules/edge_node/operations/operations.service.h"

namespace service::edge_node {

namespace module_pb = ::iot::edge::v1;

namespace {

using Type = ruvia::db_data_type;

RUVIA_MODEL(FirmwareTaskRequest, RUVIA_REQUIRED_FIELD(firmware_id, ruvia::model_string));

ruvia::task<service::common::Result<bool>> createFirmwareTask(
    service::middleware::RequestContext& c,
    ruvia::db_transaction& transaction,
    std::string_view nodeId,
    std::string_view firmwareId,
    bool keepSettings
) {
    auto queryBuilder = transaction.repository<service::entities::EdgeFirmwareEntity>().query_builder("firmware");
    queryBuilder.select({ service::entities::EdgeFirmwareEntity::column<"sha256">("firmware").select(), service::entities::EdgeFirmwareEntity::column<"size_bytes">("firmware").select() }).join<service::entities::EdgeNodeEntity>(ruvia::db_join_type::inner, "node", service::entities::EdgeNodeEntity::column<"id">("node").to_expr() == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid)).where(service::entities::EdgeFirmwareEntity::column<"id">("firmware").to_expr() == ruvia::db_expr::value(firmwareId).cast(ruvia::db_data_type::uuid));
    const auto firmware = co_await queryBuilder.get_first();
    if (!firmware) {
        co_return service::common::err(17001, "固件不存在", 404);
    }
    const auto taskId = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    module_pb::FirmwareUpdateRequest request;
    std::uint8_t bytes[32]{};
    if (!service::common::uuidBytes(taskId, std::span(bytes).first<16>())) {
        co_return service::common::err(17010, "固件请求 ID 无效", 500);
    }
    const auto requestId = EdgeOperationService::binary(bytes, 16);
    if (ruvia::decode_hex(firmware->get<"sha256">(), std::as_writable_bytes(std::span(bytes))) != sizeof(bytes)) {
        co_return service::common::err(17010, "固件摘要无效", 500);
    }
    const auto size = firmware->get<"size_bytes">();
    if (size <= 0) {
        co_return service::common::err(17010, "固件请求元数据无效", 500);
    }
    request.set_request_id(requestId);
    request.set_download_url("");
    request.set_sha256(EdgeOperationService::binary(bytes, 32));
    request.set_size_bytes(static_cast<std::uint64_t>(size));
    request.set_keep_settings(keepSettings);
    FirmwareTaskRequest metadata;
    metadata.set<"firmware_id">(firmwareId);
    if (auto staged = co_await EdgeOperationService::stageTask(c, transaction, message::edge::NodeOperation::QueueFirmware, nodeId, taskId, ruvia::to_json(metadata), request); !staged) {
        co_return service::common::err(std::move(staged.error()));
    }
    co_return true;
}

ruvia::task<void> lockFirmwareStorage(ruvia::db_transaction& transaction) {
    // 与后台回收使用同一事务锁；同一 Worker 只使用此事务的连接。
    co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kFirmwareStorageClass, service::message::lock::kFirmwareStorageObject);
}

ruvia::task<std::string> findReusableFirmwareOnDisk(service::middleware::RequestContext& c, std::string_view hash, std::int64_t bytes) {
    auto queryBuilder = db(c).repository<service::entities::EdgeFirmwareEntity>().query_builder();
    queryBuilder.select({ { "id", ruvia::db_expr::column(service::entities::EdgeFirmwareEntity::column_name<"id">()).cast(Type::text) }, service::entities::EdgeFirmwareEntity::column<"storage_path">().select() })
        .where(ruvia::db_expr::column(service::entities::EdgeFirmwareEntity::column_name<"sha256">()) == hash)
        .and_where(ruvia::db_expr::column(service::entities::EdgeFirmwareEntity::column_name<"size_bytes">()) == bytes)
        .order_by(ruvia::db_expr::column(service::entities::EdgeFirmwareEntity::column_name<"created_at">()), ruvia::order_direction::desc);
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

ruvia::task<service::common::Result<bool>> createReusableFirmwareTask(
    service::middleware::RequestContext& c,
    ruvia::db_transaction& transaction,
    std::string_view nodeId,
    std::string_view firmwareId,
    bool keepSettings
) {
    co_await lockFirmwareStorage(transaction);
    ruvia::db_find_options options;
    options.where_ = ruvia::db_expr::column(service::entities::EdgeFirmwareEntity::column_name<"id">()) == ruvia::db_expr::value(firmwareId).cast(Type::uuid);
    if (!co_await transaction.repository<service::entities::EdgeFirmwareEntity>().exists(options)) {
        co_await transaction.rollback();
        co_return false;
    }
    co_return co_await createFirmwareTask(c, transaction, nodeId, firmwareId, keepSettings);
}

ruvia::task<service::common::Result<void>> validateFirmwareTarget(service::middleware::RequestContext& c, std::string_view nodeId) {
    if (auto access = co_await EdgeAccessService::requireNodeAccess(c, nodeId, "manage"); !access) {
        co_return service::common::err(std::move(access.error()));
    }
    co_return co_await EdgeAccessService::requireNodeCapability(c, nodeId, "firmwareUpdate", "远程刷写");
}

ruvia::task<service::common::Result<std::filesystem::path>> prepareFirmwareUpload(service::middleware::RequestContext& c, std::string_view nodeId) {
    if (auto valid = co_await validateFirmwareTarget(c, nodeId); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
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
        co_return service::common::err(17010, "无法创建固件目录", 500);
    }
    co_return *directory;
}

ruvia::task<service::common::Result<void>> finishFirmwareUpload(
    service::middleware::RequestContext& c,
    std::string_view nodeId,
    const FirmwareUploadBody& body,
    const std::filesystem::path& uploadedPath,
    std::string_view hash,
    std::int64_t bytes
) {
    auto directoryResult = co_await prepareFirmwareUpload(c, nodeId);
    if (!directoryResult) {
        co_return service::common::err(std::move(directoryResult.error()));
    }
    const auto& directory = *directoryResult;
    const auto source = uploadedPath.lexically_normal();
    if (source.empty() || source.parent_path() != directory ||
        source.extension() != ".upload" || !ruvia::uuid::try_parse(source.stem().string()) ||
        hash.size() != 64 || bytes != body.get<"sizeBytes">()) {
        co_return service::common::err(17017, "固件上传尚未完成", 400);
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
        co_return service::common::err(17017, "固件大小校验失败", 400);
    }
    const auto reusableId = co_await findReusableFirmwareOnDisk(c, hash, bytes);
    const auto newStorageId = source.stem().string();
    const auto destination = directory / (newStorageId + ".bin");
    bool stored = false;
    std::optional<service::common::DomainError> domainFailure;
    std::exception_ptr failure;
    try {
        if (!reusableId.empty()) {
            auto reused = co_await EdgeOperationService::commitTask(c, nodeId, [&c, nodeId, &reusableId, &body](ruvia::db_transaction& transaction) {
                return createReusableFirmwareTask(c, transaction, nodeId, reusableId, body.get<"keepSettings">());
            });
            if (!reused) {
                domainFailure = std::move(reused.error());
            } else {
                stored = *reused;
            }
        }
        if (!domainFailure && !stored) {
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
                domainFailure = service::common::DomainError::of(17014, "无法保存固件文件", 500);
            } else {
                stored = true;
                // 提交结果不确定时保留文件，由后台在确认无引用且超过保留期后回收。
                auto committed = co_await EdgeOperationService::commitTask(c, nodeId, [&c, nodeId, &body, &newStorageId, &destination, hash, bytes](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<bool>> {
                    co_await lockFirmwareStorage(transaction);
                    const auto fileName = std::filesystem::path(std::string(body.get<"fileName">().view())).filename().string();
                    const auto storagePath = destination.string();
                    const std::array<std::string_view, 7> queryColumns{ service::entities::EdgeFirmwareEntity::column_name<"id">(), service::entities::EdgeFirmwareEntity::column_name<"version">(), service::entities::EdgeFirmwareEntity::column_name<"file_name">(), service::entities::EdgeFirmwareEntity::column_name<"storage_path">(), service::entities::EdgeFirmwareEntity::column_name<"sha256">(), service::entities::EdgeFirmwareEntity::column_name<"size_bytes">(), service::entities::EdgeFirmwareEntity::column_name<"created_by">() };
                    auto queryBuilder = transaction.repository<service::entities::EdgeFirmwareEntity>().insert_builder();
                    ruvia::db_values_builder queryValues(queryColumns);
                    queryValues.row({ ruvia::db_expr::value(newStorageId).cast(Type::uuid), ruvia::db_expr::value(""), ruvia::db_expr::value(fileName), ruvia::db_expr::value(storagePath), ruvia::db_expr::value(hash), ruvia::db_expr::value(bytes).cast(Type::big_int), ruvia::db_expr::value(c.userId).cast(Type::uuid) });
                    queryBuilder.insert_from(queryColumns, queryValues.query());
                    (void)co_await queryBuilder.execute();
                    co_return co_await createFirmwareTask(c, transaction, nodeId, newStorageId, body.get<"keepSettings">());
                });
                if (!committed) {
                    domainFailure = std::move(committed.error());
                }
            }
        }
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
    if (domainFailure) {
        co_return service::common::err(std::move(*domainFailure));
    }
    co_return service::common::Result<void>{};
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
        const auto& port = c.worker_state<service::common::EdgeFirmwarePort>();
        if (!port) {
            LOG_WARN << "edge firmware cleanup schedule failed: stage=" << stage << " error=Edge firmware port is not registered";
            return;
        }
        port.scheduleFirmwareCleanup();
    } catch (const std::exception& error) {
        // 回收由下一次固件事件或进程重启时重算；调度失败不改变已完成的业务结果。
        LOG_WARN << "edge firmware cleanup schedule failed: stage=" << stage << " error=" << error.what();
    }
}

ruvia::task<service::common::Result<bool>> FirmwareService::reuseFirmware(service::middleware::RequestContext& c, std::string_view nodeId, const FirmwareReuseBody& body) {
    if (auto valid = co_await validateFirmwareTarget(c, nodeId); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    const auto hash = body.get<"sha256">().view();
    if (!ruvia::is_lower_hex(hash, 64)) {
        co_return service::common::err(17017, "固件摘要无效", 400);
    }
    const auto candidateId = co_await findReusableFirmwareOnDisk(c, hash, body.get<"sizeBytes">());
    if (candidateId.empty()) {
        co_return false;
    }
    co_return co_await EdgeOperationService::commitTask(c, nodeId, [&c, nodeId, &candidateId, &body](ruvia::db_transaction& transaction) {
        return createReusableFirmwareTask(c, transaction, nodeId, candidateId, body.get<"keepSettings">());
    });
}

ruvia::task<service::common::Result<void>> FirmwareService::uploadFirmware(service::middleware::RequestContext& c, std::string_view nodeId, const FirmwareUploadBody& configuration) {
    auto& reader = c.connection().body_stream();
    auto directoryResult = co_await prepareFirmwareUpload(c, nodeId);
    if (!directoryResult) {
        co_return service::common::err(std::move(directoryResult.error()));
    }
    const auto directory = std::move(*directoryResult);
    const auto uploadId = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    const auto expectedSize = static_cast<std::uint64_t>(configuration.get<"sizeBytes">());
    std::shared_ptr<FirmwareUpload> file;
    std::optional<service::common::DomainError> domainFailure;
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
        while (!domainFailure) {
            auto chunk = co_await reader.read();
            if (!chunk) {
                break;
            }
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
                    domainFailure = service::common::DomainError::of(17017, "固件内容超出声明大小", 400);
                    break;
                }
                remaining = remaining.subspan(bytes.size());
            }
        }
        std::string hash;
        if (!domainFailure) {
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
                domainFailure = service::common::DomainError::of(17017, "固件上传尚未完成", 400);
            }
        }
        if (!domainFailure) {
            if (const auto user = service::middleware::tryRequireAuth(c.connection()); !user) {
                domainFailure = user.error();
            } else if (const auto auth = service::middleware::authPort(c); !auth) {
                domainFailure = auth.error();
            } else if (auto permitted = co_await (*auth)->requirePermission(c, c.userId, "iot:edge:firmware"); !permitted) {
                domainFailure = std::move(permitted.error());
            } else if (auto finished = co_await finishFirmwareUpload(c, nodeId, configuration, file->path, hash, static_cast<std::int64_t>(file->received)); !finished) {
                domainFailure = std::move(finished.error());
            }
        }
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
    if (domainFailure) {
        co_return service::common::err(std::move(*domainFailure));
    }
    co_return service::common::Result<void>{};
}

} // namespace service::edge_node
