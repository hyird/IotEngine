#include "service/modules/device/device.service.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/entity_interop.h>

#include "service/common/database/entity_patch.h"
#include "service/common/database/expression.h"
#include "service/common/edge/snapshot.port.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/port.h"
#include "service/entities/device.entity.h"
#include "service/entities/edge_node.entity.h"
#include "service/entities/link.entity.h"
#include "service/entities/protocol.entity.h"
#include "service/infra/database/commit.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device/device_validation.internal.h"
#include "service/modules/device/external_io/external_io.service.h"
#include "service/modules/device_access/device_access.service.h"
#include "service/modules/link/endpoint/endpoint.service.h"
#include "service/modules/system/auth/auth.service.h"

namespace service::device {

namespace {

namespace sql = service::common::database;

std::string str(const std::optional<ruvia::model_string>& value) {
    return value ? std::string(value->view()) : std::string{};
}

std::string_view ioModel(const auto& body) {
    const auto& io = body.template get<"externalIo">();
    return io ? io->template get<"protocolConfigId">().view() : std::string_view{};
}

auto linkProtocolQuery(ruvia::db_transaction& transaction, std::string_view linkId, std::string_view configId) {
    using Link = service::entities::LinkEntity;
    using Model = service::entities::ProtocolConfigEntity;
    auto query = transaction.repository<Link>().query_builder("l");
    query.join_using<Model>(ruvia::db_join_type::inner, "p", { Link::column_name<"protocol">() })
        .where(Link::column<"id">("l") == linkId && Model::column<"id">("p") == configId && Link::column<"deleted_at">("l").is_null() && Model::column<"deleted_at">("p").is_null());
    return query;
}

struct DeviceWrite final {
    bool device{};
    bool configuration{};
    bool statusChanged{};
    bool codeChanged{};
    bool groupChanged{};
    bool retiredDebug{};
    std::string links;
    std::string ioNodes;
    std::array<std::string, 2> snapshots;

    static void add(std::string& ids, std::string_view id) {
        if (!ids.empty()) {
            if (ids == id) {
                return;
            }
            ids.push_back(',');
        }
        ids.append(id);
    }

    void notify(middleware::RequestContext& c, std::string_view id) const {
        namespace topic = message::live::topic;
        if (groupChanged) {
            common::changed(c, topic::kDeviceAccess, id);
        }
        if (statusChanged || codeChanged) {
            common::policiesChanged(c, statusChanged ? topic::kDevice : topic::kAlertRule, id);
        }
        if (configuration) {
            common::configurationChanged(c, id);
        }
        if (retiredDebug) {
            common::outboxPublished(c);
        }
        if (device) {
            common::changed(c, message::live::topic::kDevice, id);
        }
        if (!links.empty()) {
            common::changed(c, message::live::topic::kLink, links);
        }
        if (!ioNodes.empty()) {
            common::changed(c, message::live::topic::kEdgeIo, ioNodes);
        }
        if (!snapshots[0].empty() || !snapshots[1].empty()) {
            common::outboxReady(c);
        }
    }

    ruvia::task<service::common::Result<void>> deliver(middleware::RequestContext& c) const {
        for (const auto& eventId : snapshots) {
            if (!eventId.empty()) {
                if (auto queued = co_await common::queueEdgeSnapshot(c, eventId); !queued) {
                    co_return service::common::err(std::move(queued.error()));
                }
            }
        }
        co_return service::common::Result<void>{};
    }
};

} // namespace

ruvia::task<service::common::Result<void>> DeviceService::create(service::middleware::RequestContext& c, const CreateDeviceBody& input) {
    const auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    const auto result = co_await infra::database::commitAndNotify(infra::database::onRow<service::entities::ProtocolConfigEntity>(c, input.get<"protocolConfigId">().view()), [&c, &input, &id](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<DeviceWrite>> {
        DeviceWrite write;
        const auto& body = input;
        if (auto valid = co_await detail::validateGroup(transaction, body.get<"groupId">()); !valid) {
            co_return service::common::err(std::move(valid.error()));
        }
        std::string resolvedLinkId = str(body.get<"linkId">());
        (void)co_await detail::lockModels(transaction, {}, body.get<"protocolConfigId">().view(), ioModel(body));
        if (auto locked = co_await detail::lockConnectionNodes(transaction, {}, body.get<"edgeConnection">() ? str(body.get<"edgeConnection">()->get<"edgeNodeId">()) : std::string{}, resolvedLinkId, true); !locked) {
            co_return service::common::err(std::move(locked.error()));
        }
        if (body.get<"edgeConnection">()) {
            if (!resolvedLinkId.empty()) {
                co_return service::common::err(18002, "本地链路和边缘连接不能同时配置", 400);
            }
            auto endpoint = co_await service::link::LinkEndpointService::configure(c, transaction, *body.get<"edgeConnection">());
            if (!endpoint) {
                co_return service::common::err(std::move(endpoint.error()));
            }
            resolvedLinkId = std::move(endpoint->id);
            if (endpoint->changed) {
                write.links = resolvedLinkId;
            }
        }

        if (!resolvedLinkId.empty()) {
            co_await detail::lockLinks(transaction, {}, resolvedLinkId, true);
        }
        if (auto valid = co_await detail::validateDevice(c, transaction, resolvedLinkId, body); !valid) {
            co_return service::common::err(std::move(valid.error()));
        }
        if (auto unique = co_await detail::ensureUnique(transaction, resolvedLinkId, body.get<"name">().view(), body.get<"deviceCode">().view()); !unique) {
            co_return service::common::err(std::move(unique.error()));
        }
        if (auto valid = co_await detail::validateRuntimeIdentity(transaction, resolvedLinkId, body); !valid) {
            co_return service::common::err(std::move(valid.error()));
        }
        const auto& linkId = resolvedLinkId;
        auto channelQueryBuilder = transaction.repository<service::entities::LinkEntity>().query_builder();
        channelQueryBuilder.select({ { "edge_node_id", ruvia::db_expr::coalesce({ sql::text(ruvia::db_expr::column(service::entities::LinkEntity::column_name<"edge_node_id">())), ruvia::db_expr::value("") }) }, service::entities::LinkEntity::column<"protocol">().select() }).where((ruvia::db_expr::column(service::entities::LinkEntity::column_name<"id">()) == sql::uuid(linkId)) && ruvia::db_expr::column(service::entities::LinkEntity::column_name<"deleted_at">()).is_null());
        const auto channel = co_await channelQueryBuilder.get_first();
        if (!channel) {
            co_return service::common::err(18003, "通道不存在", 400);
        }
        std::string edgeNodeId(channel->get<"edge_node_id">());
        const auto protocolConfigId = body.get<"protocolConfigId">().view();
        service::entities::DeviceEntity device;
        ruvia::apply_model_patch(device, body);
        device.set<"id">(id)
            .set<"link_id">(linkId)
            .set<"protocol_config_id">(protocolConfigId)
            .set<"protocol_params">(detail::protocolParametersJson(body, !edgeNodeId.empty()))
            .set<"created_by">(c.userId);
        if (const auto& group = body.get<"groupId">(); group && !group->view().empty()) {
            device.set<"group_id">(*group);
        }
        if (device.has_value<"remark">() && device.get<"remark">().empty()) {
            device.set_null<"remark">();
        }
        (void)co_await transaction.repository<service::entities::DeviceEntity>().insert(device);
        write.device = true;
        write.configuration = true;
        const auto derivedRulesPort = common::tryPort<common::DerivedPointPort>(c, "Derived point port is not registered");
        if (!derivedRulesPort) {
            co_return service::common::err(derivedRulesPort.error());
        }
        const auto& derivedRules = **derivedRulesPort;
        if (channel->get<"protocol">() == "ExternalIO") {
            DeviceExternalIoBody io{};
            io.set<"protocolConfigId">(protocolConfigId);
            if (auto valid = DeviceExternalIoService::validateStandalone(body, protocolConfigId); !valid) {
                co_return service::common::err(std::move(valid.error()));
            }
            if (auto saved = co_await DeviceExternalIoService::save(derivedRules, transaction, id, linkId, protocolConfigId, io); !saved) {
                co_return service::common::err(std::move(saved.error()));
            }
            write.ioNodes = edgeNodeId;
        } else if (body.get<"externalIo">()) {
            if (auto saved = co_await DeviceExternalIoService::save(derivedRules, transaction, id, linkId, protocolConfigId, *body.get<"externalIo">()); !saved) {
                co_return service::common::err(std::move(saved.error()));
            }
            write.ioNodes = edgeNodeId;
        }
        if (auto valid = co_await detail::requireEdgeDerivedFunctions(derivedRules, transaction, id); !valid) {
            co_return service::common::err(std::move(valid.error()));
        }
        co_await service::auth::ResourceAcl::grantCreatorManage(
            transaction,
            c.worker_state<service::common::UuidV7State>(),
            c.userId,
            "device",
            id
        );
        auto snapshot = co_await service::common::stageEdgeSnapshot(c, transaction, edgeNodeId, c.userId);
        if (!snapshot) {
            co_return service::common::err(std::move(snapshot.error()));
        }
        write.snapshots[0] = std::move(*snapshot);
        co_return write;
    },
                                                                  [&](const DeviceWrite& write) {
                                                                      write.notify(c, id);
                                                                      common::changed(c, message::live::topic::kAuth);
                                                                  });
    if (!result) {
        co_return service::common::err(result.error());
    }
    co_return co_await result->deliver(c);
}

ruvia::task<service::common::Result<void>> DeviceService::reorder(service::middleware::RequestContext& c, const ReorderDevicesBody& body) {
    std::vector<std::string> ids;
    std::set<std::string_view> seen;
    ids.reserve(body.get<"deviceIds">().size());
    for (const auto& entry : body.get<"deviceIds">()) {
        const auto id = ruvia::uuid::try_parse(entry.view());
        if (!id || !seen.emplace(ids.emplace_back(id->to_string())).second) {
            co_return service::common::err(18002, "设备排序列表包含无效或重复的设备 ID", 400);
        }
    }
    if (auto access = co_await DeviceAccessService::requireAll(c, ids, DeviceAccessLevel::owner); !access) {
        co_return service::common::err(std::move(access.error()));
    }

    using Device = service::entities::DeviceEntity;
    using Group = service::entities::DeviceGroupEntity;
    using Expr = ruvia::db_expr;
    const auto groupId = body.get<"groupId">() ? body.get<"groupId">()->view() : std::string_view{};
    const auto& witnessId = *std::min_element(ids.begin(), ids.end());
    const auto ordered = co_await infra::database::commitAndNotify(infra::database::onRow<Device>(c, witnessId), [&](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<entities::DeviceOrderResult>> {
        auto devices = transaction.with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot).repository<Device>();
        auto result = devices.query_builder();
        ruvia::db_query incoming;
        for (std::size_t i = 0; i < ids.size(); ++i) {
            incoming.values({ sql::uuid(ids[i]), sql::integer(static_cast<std::int64_t>(i)) });
        }
        const std::array<ruvia::borrowed_text, 2> columns{ { "id", "position" } };
        result.with("incoming", incoming, { .columns_ = columns });

        // 与单设备写入同序：先验证并锁定目标组，再按 ID 锁设备。
        auto validGroup = sql::boolean(true).is_true();
        if (!groupId.empty()) {
            ruvia::db_query group;
            group.select(Group::column<"id">("g").to_expr())
                .from(Group::table_name(), "g")
                .where(Group::column<"id">("g") == groupId && Group::column<"deleted_at">("g").is_null())
                .lock({ .mode_ = ruvia::db_row_lock::share });
            result.with("valid_group", group);
            ruvia::db_query valid;
            valid.select(sql::integer(1)).from("valid_group");
            validGroup = ruvia::db_predicate::exists(valid);
        }

        // Check the complete set under ordered row locks before applying any changes.
        ruvia::db_query locked;
        const auto id = Device::column<"id">("d").to_expr();
        locked.select({ id, Expr::table_column("incoming", "position"), Device::column<"group_id">("d").to_expr(), Expr(ruvia::pg_expr::json_get(Device::column<"protocol_params">("d").to_expr(), "sort_order")).as("old_position") })
            .from(Device::table_name(), "d")
            .join(ruvia::db_join_type::inner, "incoming", "incoming", id == Expr::table_column("incoming", "id"))
            .where(Device::column<"deleted_at">("d").is_null() && validGroup)
            .order_by(id)
            .lock({ .mode_ = ruvia::db_row_lock::update });
        result.with("locked", locked);
        ruvia::db_query count;
        count.select(Expr::count()).from("locked");
        const auto complete = Expr::subquery(count) == Expr::value(static_cast<std::int64_t>(ids.size()));
        auto update = devices.update_builder("target");
        ruvia::pg_write_query_builder(update).update_from_cte("locked");
        const auto params = Device::column<"protocol_params">("target").to_expr();
        const auto position = Expr::call("to_jsonb", { Expr::table_column("locked", "position") });
        auto changed = Expr::table_column("locked", "old_position").is_distinct_from(position);
        const auto moved = Expr::table_column("locked", "group_id").is_distinct_from(sql::nullableUuid(groupId));
        update.set(Device::column<"protocol_params">().set(ruvia::pg_expr::jsonb_set(params, { "sort_order" }, position)))
            .set(Device::column<"updated_at">().set_now())
            .where(Device::column<"id">("target").to_expr() == Expr::table_column("locked", "id"))
            .and_where(complete);
        if (body.is_present<"groupId">()) {
            update.set(Device::column<"group_id">().set_null_if_empty(groupId));
            changed = changed || moved;
        }
        update.and_where(changed).returning({ Device::column<"id">("target").select() });
        result.with("updated", update.query()).from_nothing();
        ruvia::db_query updated;
        updated.select(Expr::call("string_agg", { sql::text(Expr::table_column("updated", "id")), sql::text(",") })).from("updated");
        auto movedIds = sql::text("");
        if (body.is_present<"groupId">()) {
            ruvia::db_query members;
            members.select(Expr::call("string_agg", { sql::text(Expr::table_column("locked", "id")), sql::text(",") })).from("locked").where(moved);
            movedIds = Expr::coalesce({ Expr::subquery(members), sql::text("") });
        }
        result.select({ { "complete", complete }, { "valid_group", validGroup }, { "updated_ids", Expr::coalesce({ Expr::subquery(updated), sql::text("") }) }, { "moved_ids", movedIds } });
        auto outcome = (co_await result.get_first<entities::DeviceOrderResult>()).value();
        if (!outcome.get<"valid_group">()) {
            co_return service::common::err(18003, "设备分组不存在", 400);
        }
        if (!outcome.get<"complete">()) {
            co_return service::common::err(18001, "设备不存在", 404);
        }
        co_return outcome;
    },
                                                                   [&c](const entities::DeviceOrderResult& outcome) {
                                                                       if (const auto& movedIds = outcome.get<"moved_ids">(); !movedIds.empty()) {
                                                                           common::changed(c, message::live::topic::kDeviceAccess, movedIds);
                                                                       }
                                                                       if (const auto& updatedIds = outcome.get<"updated_ids">(); !updatedIds.empty()) {
                                                                           common::changed(c, message::live::topic::kDevice, updatedIds);
                                                                       }
                                                                   });
    if (!ordered) {
        co_return service::common::err(ordered.error());
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> DeviceService::update(service::middleware::RequestContext& c, std::string_view id, const UpdateDeviceBody& input) {
    const auto& body = input;
    if (auto access = co_await DeviceAccessService::require(c, id, DeviceAccessLevel::owner); !access) {
        co_return service::common::err(std::move(access.error()));
    }
    const auto result = co_await infra::database::commitAndNotify(infra::database::onRow<service::entities::DeviceEntity>(c, id), [&c, id, &body](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<DeviceWrite>> {
        DeviceWrite write;
        std::string resolvedLinkId = str(body.get<"linkId">());
        const bool changingLink = !resolvedLinkId.empty() || body.get<"edgeConnection">();
        const bool identity = changingLink || body.get<"protocolConfigId">() || body.get<"deviceCode">() || body.get<"slaveId">() || body.get<"targetId">() || body.get<"registration">() || body.get<"parameters">();
        const bool configuration = identity || body.is_present<"externalIo">() || body.get<"heartbeat">() || body.get<"timezone">() || body.get<"modbusMode">() || body.get<"remoteControl">() || body.get<"onlineTimeout">();
        if (auto valid = co_await detail::validateGroup(transaction, body.get<"groupId">()); !valid) {
            co_return service::common::err(std::move(valid.error()));
        }
        const auto currentResult = co_await detail::currentConnection(transaction, id, configuration, str(body.get<"protocolConfigId">()), ioModel(body));
        if (!currentResult) {
            co_return service::common::err(currentResult.error());
        }
        const auto& current = *currentResult;
        const auto& currentEdgeNodeId = current.get<"edge_node_id">();
        if (configuration) {
            if (auto locked = co_await detail::lockConnectionNodes(transaction, currentEdgeNodeId, body.get<"edgeConnection">() ? str(body.get<"edgeConnection">()->get<"edgeNodeId">()) : std::string{}, resolvedLinkId, changingLink); !locked) {
                co_return service::common::err(std::move(locked.error()));
            }
        }
        if (body.get<"edgeConnection">()) {
            if (!resolvedLinkId.empty()) {
                co_return service::common::err(18002, "本地链路和边缘连接不能同时配置", 400);
            }
            auto endpoint = co_await service::link::LinkEndpointService::configure(c, transaction, *body.get<"edgeConnection">(), id);
            if (!endpoint) {
                co_return service::common::err(std::move(endpoint.error()));
            }
            resolvedLinkId = std::move(endpoint->id);
            if (endpoint->changed) {
                write.links = resolvedLinkId;
            }
        }
        const auto& currentLinkId = current.get<"link_id">();
        const auto& currentProtocolConfigId = current.get<"protocol_config_id">();
        const auto& currentExecution = current.get<"execution">();
        const auto& targetLinkId = resolvedLinkId.empty() ? currentLinkId : resolvedLinkId;
        const std::string_view targetProtocolConfigId = body.get<"protocolConfigId">() ? body.get<"protocolConfigId">()->view() : std::string_view(currentProtocolConfigId);
        const bool connectionChanged = targetLinkId != currentLinkId || targetProtocolConfigId != currentProtocolConfigId;
        const bool hadIo = !current.get<"io_config_id">().empty();
        using Link = service::entities::LinkEntity;
        std::optional<Link> target;
        if (configuration) {
            co_await detail::lockLinks(transaction, currentLinkId, targetLinkId, identity);
            if (auto valid = co_await detail::validateDevice(c, transaction, targetLinkId, body, currentProtocolConfigId); !valid) {
                co_return service::common::err(std::move(valid.error()));
            }
            auto targetQueryBuilder = linkProtocolQuery(transaction, targetLinkId, targetProtocolConfigId);
            targetQueryBuilder.select({ Link::column<"edge_node_id">("l").coalesce_text(), Link::column<"protocol">("l").select() });
            target = co_await targetQueryBuilder.get_first();
            if (!target) {
                co_return service::common::err(18003, "通道或设备类型不存在，或协议不一致", 400);
            }
        }
        const auto& targetEdgeNodeId = target ? target->get<"edge_node_id">() : currentEdgeNodeId;
        const bool targetEdge = !targetEdgeNodeId.empty();
        const bool standaloneIo = target && target->get<"protocol">() == "ExternalIO";
        const bool ioChanged = connectionChanged || body.is_present<"externalIo">() || (standaloneIo && !hadIo);
        std::optional<DeviceExternalIoBody> retainedIo;
        const DeviceExternalIoBody* ioConfiguration = nullptr;
        if (standaloneIo) {
            if (auto valid = DeviceExternalIoService::validateStandalone(body, targetProtocolConfigId); !valid) {
                co_return service::common::err(std::move(valid.error()));
            }
            retainedIo.emplace().set<"protocolConfigId">(targetProtocolConfigId);
        } else if (body.is_present<"externalIo">()) {
            ioConfiguration = body.get<"externalIo">() ? &*body.get<"externalIo">() : nullptr;
        } else if (ioChanged && hadIo) {
            retainedIo = co_await DeviceExternalIoService::load(transaction.repository<service::entities::ExternalIoSourceEntity>(), id);
        }
        if (retainedIo) {
            ioConfiguration = &*retainedIo;
        }
        if (ioChanged && hadIo) {
            co_await DeviceExternalIoService::clear(transaction, id);
            write.ioNodes = currentEdgeNodeId;
        }
        const auto name = body.get<"name">() ? body.get<"name">()->view() : std::string_view{};
        const auto code = body.get<"deviceCode">() ? body.get<"deviceCode">()->view() : (targetLinkId != currentLinkId ? std::string_view(current.get<"device_code">()) : std::string_view{});
        if (auto unique = co_await detail::ensureUnique(transaction, targetLinkId, name, code, id); !unique) {
            co_return service::common::err(std::move(unique.error()));
        }
        const bool clearTarget = connectionChanged && !body.get<"targetId">();
        if (identity || body.get<"heartbeat">()) {
            if (auto valid = co_await detail::validateRuntimeIdentity(transaction, targetLinkId, body, id, clearTarget); !valid) {
                co_return service::common::err(std::move(valid.error()));
            }
        }

        using Device = service::entities::DeviceEntity;
        Device currentEntity;
        currentEntity.set<"name">(current.get<"name">())
            .set<"link_id">(currentLinkId)
            .set<"protocol_config_id">(currentProtocolConfigId)
            .set<"status">(current.get<"status">());
        if (current.get<"group_id">().empty()) {
            currentEntity.set_null<"group_id">();
        } else {
            currentEntity.set<"group_id">(current.get<"group_id">());
        }
        if (current.is_null<"remark">()) {
            currentEntity.set_null<"remark">();
        } else {
            currentEntity.set<"remark">(current.get<"remark">());
        }

        Device changes;
        ruvia::apply_model_patch(changes, body);
        if (targetLinkId != currentLinkId) {
            changes.set<"link_id">(targetLinkId);
        }
        if (body.get<"protocolConfigId">()) {
            changes.set<"protocol_config_id">(targetProtocolConfigId);
        }
        if (changes.has_value<"remark">() && changes.get<"remark">().empty()) {
            changes.set_null<"remark">();
        }
        service::common::discardUnchangedColumns(changes, currentEntity);

        const auto& group = body.get<"groupId">();
        write.groupChanged = group && (group->view().empty() ? !current.get<"group_id">().empty() : ruvia::uuid::try_parse(group->view())->to_string() != current.get<"group_id">());
        const auto patch = detail::protocolParametersJson(body, targetEdge);
        const bool hasPatch = patch != "{}";
        const auto sort = body.get<"sortOrder">();
        write.statusChanged = body.get<"status">() && body.get<"status">()->view() != current.get<"status">();
        write.codeChanged = body.get<"deviceCode">() && body.get<"deviceCode">()->view() != current.get<"device_code">();
        write.configuration = connectionChanged || ioChanged || hasPatch || write.statusChanged || changes.is_set<"name">() || !write.links.empty();
        if (changes.is_dirty() || write.groupChanged || sort || hasPatch || clearTarget) {
            auto updateBuilder = transaction.repository<Device>().update_builder();
            if (changes.is_dirty()) {
                updateBuilder.set(changes);
            }
            if (write.groupChanged) {
                updateBuilder.set(Device::column<"group_id">().set_null_if_empty(group->view()));
            }
            if (clearTarget || hasPatch || sort) {
                // 只替换提交的顶层字段；parameters 内的 null 属于业务数据。
                auto params = Device::column<"protocol_params">().to_expr();
                if (clearTarget) {
                    params = ruvia::pg_expr::json_delete(params, "target_id");
                }
                if (hasPatch) {
                    params = ruvia::pg_expr::json_concat(params, ruvia::db_expr::value(patch).cast(ruvia::db_data_type::jsonb));
                }
                if (sort) {
                    const auto value = ruvia::db_expr::value(*sort).cast(ruvia::db_data_type::big_int);
                    params = ruvia::pg_expr::jsonb_set(params, { "sort_order" }, ruvia::db_expr::call("to_jsonb", { value }));
                }
                updateBuilder.set(Device::column<"protocol_params">().set(params));
            }
            updateBuilder.set(Device::column<"updated_at">().set_now()).where(Device::column<"id">() == id);
            write.device = (co_await updateBuilder.execute()).affected_rows() != 0;
        }
        if (ioChanged) {
            const auto derivedRulesPort = common::tryPort<common::DerivedPointPort>(c, "Derived point port is not registered");
            if (!derivedRulesPort) {
                co_return service::common::err(derivedRulesPort.error());
            }
            const auto& derivedRules = **derivedRulesPort;
            if (ioConfiguration) {
                if (auto saved = co_await DeviceExternalIoService::save(derivedRules, transaction, id, targetLinkId, targetProtocolConfigId, *ioConfiguration); !saved) {
                    co_return service::common::err(std::move(saved.error()));
                }
                DeviceWrite::add(write.ioNodes, targetEdgeNodeId);
            }
            if (auto valid = co_await detail::requireEdgeDerivedFunctions(derivedRules, transaction, id); !valid) {
                co_return service::common::err(std::move(valid.error()));
            }
        }
        if (connectionChanged && currentExecution == "edge" && co_await service::link::LinkEndpointService::retireUnused(transaction, currentLinkId)) {
            DeviceWrite::add(write.links, currentLinkId);
        }
        if (write.configuration) {
            write.device = true;
            auto currentSnapshot = co_await service::common::stageEdgeSnapshot(c, transaction, currentEdgeNodeId, c.userId);
            if (!currentSnapshot) {
                co_return service::common::err(std::move(currentSnapshot.error()));
            }
            write.snapshots[0] = std::move(*currentSnapshot);
            if (targetEdgeNodeId != currentEdgeNodeId) {
                auto targetSnapshot = co_await service::common::stageEdgeSnapshot(c, transaction, targetEdgeNodeId, c.userId);
                if (!targetSnapshot) {
                    co_return service::common::err(std::move(targetSnapshot.error()));
                }
                write.snapshots[1] = std::move(*targetSnapshot);
            }
        }
        co_return write;
    },
                                                                  [&](const DeviceWrite& write) {
                                                                      write.notify(c, id);
                                                                  });
    if (!result) {
        co_return service::common::err(result.error());
    }
    co_return co_await result->deliver(c);
}

ruvia::task<service::common::Result<void>> DeviceService::remove(service::middleware::RequestContext& c, std::string_view id) {
    if (auto access = co_await DeviceAccessService::require(c, id, DeviceAccessLevel::owner); !access) {
        co_return service::common::err(std::move(access.error()));
    }
    const auto result = co_await infra::database::commitAndNotify(infra::database::onRow<service::entities::DeviceEntity>(c, id), [&c, id](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<DeviceWrite>> {
        DeviceWrite write;
        const auto currentResult = co_await detail::currentConnection(transaction, id, true);
        if (!currentResult) {
            co_return service::common::err(currentResult.error());
        }
        const auto& current = *currentResult;
        const auto& edgeNodeId = current.get<"edge_node_id">();
        if (auto locked = co_await detail::lockConnectionNodes(transaction, edgeNodeId, {}, {}, true); !locked) {
            co_return service::common::err(std::move(locked.error()));
        }
        co_await detail::lockLinks(transaction, {}, current.get<"link_id">(), true);
        auto removeQueryBuilder = transaction.repository<service::entities::DeviceEntity>().update_builder();
        removeQueryBuilder.set(service::entities::DeviceEntity::column<"deleted_at">().set_now()).set(service::entities::DeviceEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(service::entities::DeviceEntity::column_name<"id">()) == sql::uuid(id));
        write.device = (co_await removeQueryBuilder.execute()).affected_rows() != 0;
        write.configuration = write.device;
        write.statusChanged = write.device;
        write.retiredDebug = write.device && current.get<"debug_enabled">();
        if (!current.get<"io_config_id">().empty()) {
            write.ioNodes = edgeNodeId;
        }
        if (!edgeNodeId.empty() && co_await service::link::LinkEndpointService::retireUnused(transaction, current.get<"link_id">())) {
            write.links = current.get<"link_id">();
        }
        auto snapshot = co_await service::common::stageEdgeSnapshot(c, transaction, edgeNodeId, c.userId);
        if (!snapshot) {
            co_return service::common::err(std::move(snapshot.error()));
        }
        write.snapshots[0] = std::move(*snapshot);
        co_return write;
    },
                                                                  [&](const DeviceWrite& write) {
                                                                      write.notify(c, id);
                                                                  });
    if (!result) {
        co_return service::common::err(result.error());
    }
    co_return co_await result->deliver(c);
}

} // namespace service::device
