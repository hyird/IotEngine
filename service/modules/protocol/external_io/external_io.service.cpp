#include "service/modules/protocol/external_io/external_io.service.h"

#include <algorithm>
#include <cctype>
#include <functional>
#include <set>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/decimal_text.h>

#include "service/common/database/expression.h"
#include "service/common/edge/edge.message.h"
#include "service/common/http/http.h"
#include "service/entities/device.entity.h"
#include "service/entities/edge_node.entity.h"
#include "service/modules/protocol/config/fields.internal.h"
#include "service/modules/protocol/validation/model.internal.h"

namespace service::protocol {

namespace {

RUVIA_MODEL(ExternalIoModelRef, RUVIA_OPTIONAL_FIELD(edgeNodeModel, ruvia::model_string));

std::string_view externalIoModel(const ExternalIoConfig& config) {
    const auto& model = config.get<"edgeNodeModel">();
    return model ? model->view() : kLegacyExternalIoModel;
}

} // namespace

ruvia::json_value ProtocolExternalIoService::externalIoConfigJson(ruvia::json_value config) {
    if (const auto model = ruvia::from_json<ExternalIoModelRef>(config); model && model->get<"edgeNodeModel">()) {
        return config;
    }
    ruvia::model_map<ruvia::json_value> fields;
    internal::overlayConfig(fields, config);
    const auto* model = fields.find("edgeNodeModel");
    if (!model || !model->is_string()) {
        fields.insert_or_assign("edgeNodeModel", ruvia::json_value::parse(ruvia::to_json(ruvia::model_string(kLegacyExternalIoModel))).value());
    }
    return ruvia::json_value::parse(ruvia::to_json(fields)).value();
}

ruvia::model_array<ExternalIoHardwareModel> ProtocolExternalIoService::externalIoModels() {
    ruvia::model_array<ExternalIoHardwareModel> result{};
    ruvia::model_array<ExternalIoHardwareChannel> channels{};
    for (const auto& range : kEcm30IoChannels) {
        for (int index = 0; index < range.count; ++index) {
            channels.emplace_back().set<"channel">(std::string(range.prefix) + std::to_string(index)).set<"kind">(range.kind).set<"controllable">(range.kind == "DO");
        }
    }
    result.emplace_back().set<"model">(kLegacyExternalIoModel).set<"channels">(std::move(channels));
    return result;
}

service::common::Result<void> ProtocolExternalIoService::validateExternalIoCapability(const ExternalIoConfig& model, std::string_view nodeModel, const message::edge::ExternalIoCapability& io) {
    if (externalIoModel(model) != nodeModel) {
        return service::common::err(16010, "外部 IO 方案的边缘节点型号不匹配", 400);
    }
    const auto& channels = io.get<"channels">();
    const auto& points = model.get<"points">();
    if (!io.get<"supported">() || !points || points->empty()) {
        return service::common::err(16010, "节点不支持该外部 IO 方案，请检查固件能力和方案点位", 400);
    }
    for (const auto& point : *points) {
        const auto supported = std::ranges::any_of(channels, [&point](const message::edge::ExternalIoChannelCapability& channel) {
            const auto kind = channel.get<"kind">().view();
            return channel.get<"channel">().view() == point.get<"channel">().view() && kind == point.get<"kind">().view() && (kind != "DO" || channel.get<"controllable">());
        });
        if (!supported) {
            return service::common::err(16010, "节点不支持方案中的 IO 通道或输出控制能力", 400);
        }
    }
    return {};
}

service::common::Result<void> ProtocolExternalIoService::validateConfig(const ruvia::json_value& config, bool complete) {
    using internal::invalidConfig;
    const auto model = internal::parseConfig<ExternalIoConfig>(config, { { "points", "外部 IO 点位配置无效" } }, "外部 IO 配置无效");
    if (!model) {
        return service::common::err(model.error());
    }
    if (externalIoModel(*model) != kLegacyExternalIoModel) {
        return invalidConfig("不支持该边缘节点型号的外部 IO");
    }
    const auto& points = model->get<"points">();
    if (complete && !points) {
        return invalidConfig("外部 IO 点位配置无效");
    }
    if (!points) {
        return {};
    }
    std::set<std::string, std::less<>> ids, channels;
    for (const auto& point : *points) {
        std::string id(point.get<"id">().view());
        std::ranges::transform(id, id.begin(), [](unsigned char value) {
            return static_cast<char>(std::tolower(value));
        });
        if (id != point.get<"id">().view()) {
            return invalidConfig("外部 IO 点位标识必须使用小写 UUID");
        }
        if (!ids.insert(std::move(id)).second) {
            return invalidConfig("外部 IO 点位标识重复");
        }
        const auto kind = point.get<"kind">().view();
        const auto channel = point.get<"channel">().view();
        const auto prefix = kind == "AI" ? "AI" : kind == "DO" ? "do"
                                                               : "di";
        if (!channel.starts_with(prefix) || channel.size() <= 2 ||
            !std::ranges::all_of(channel.substr(2), [](char value) {
                return value >= '0' && value <= '9';
            })) {
            return invalidConfig("外部 IO 通道与点位类型不匹配");
        }
        if (!channels.emplace(channel).second) {
            return invalidConfig("外部 IO 通道重复");
        }
        const auto range = std::ranges::find(kEcm30IoChannels, kind, &ExternalIoChannelRange::kind);
        const auto number = ruvia::parse_integer<int>(channel.substr(2));
        if (range == kEcm30IoChannels.end() || !number || *number < 0 || *number >= range->count || channel != std::string(range->prefix) + std::to_string(*number)) {
            return invalidConfig("该边缘节点型号不支持所选 IO 通道");
        }
        if (const auto& unit = point.get<"unit">(); unit && !unit->view().empty() &&
            (point.get<"kind">().view() != "AI" || (unit->view() != "uA" && unit->view() != "mA"))) {
            return invalidConfig("AI 单位须为 mA 或旧版 uA，DI 和 DO 不设置单位");
        }
    }
    return {};
}

ruvia::task<service::common::Result<void>> ProtocolExternalIoService::validateNodes(ruvia::db_transaction& transaction, const std::vector<std::string>& nodeIds, const ruvia::json_value& config) {
    if (nodeIds.empty()) {
        co_return service::common::Result<void>{};
    }
    const auto io = ruvia::from_json<ExternalIoConfig>(config).value();
    using Node = service::entities::EdgeNodeEntity;
    auto query = transaction.repository<Node>().query_builder();
    query.select({ Node::column<"model">().select(), Node::column<"capability">().select() })
        .where(Node::column<"id">().in(nodeIds))
        .order_by(Node::column<"id">().asc())
        .lock({ .mode_ = ruvia::db_row_lock::share });
    const auto fetchedNodes = co_await query.get_many();
    if (fetchedNodes.size() != nodeIds.size()) {
        co_return service::common::err(16009, "关联边缘节点不存在", 409);
    }
    for (const auto& node : fetchedNodes) {
        const auto capability = ruvia::parse_json<message::edge::ExternalIoNodeCapability>(node.get<"capability">());
        if (!capability) {
            co_return service::common::err(16010, "节点未声明有效的外部 IO 能力", 400);
        }
        if (auto valid = validateExternalIoCapability(io, node.get<"model">(), capability->get<"externalIo">()); !valid) {
            co_return service::common::err(std::move(valid.error()));
        }
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> ProtocolExternalIoService::requireExternalIoOutputs(
    ruvia::db_transaction& transaction,
    std::string_view nodeId,
    std::string_view deviceId,
    std::string_view schemeId,
    const ExternalIoConfig& model
) {
    using Binding = service::entities::ExternalIoBindingEntity;
    using Source = service::entities::ExternalIoSourceEntity;
    if (!model.get<"points">()) {
        co_return service::common::Result<void>{};
    }
    std::vector<std::string_view> outputs;
    for (const auto& point : *model.get<"points">()) {
        if (point.get<"kind">().view() == "DO") {
            outputs.push_back(point.get<"channel">().view());
        }
    }
    if (outputs.empty()) {
        co_return service::common::Result<void>{};
    }
    // 同 refresh_external_io_bindings：调用方先按节点排序，节点内按通道字节序取锁。
    std::ranges::sort(outputs);
    for (const auto channel : outputs) {
        ruvia::db_query lock;
        lock.select(ruvia::db_expr::call("iot_lock_io_output", { common::database::uuid(nodeId), common::database::text(channel) }));
        (void)co_await transaction.query(lock);
    }
    using Task = service::entities::EdgeTaskEntity;
    ruvia::db_predicate controls;
    for (const auto channel : outputs) {
        controls.or_where(ruvia::pg_column<Task, "request">().json_text_equals("channel", channel));
    }
    ruvia::db_find_options pending;
    pending.where_ = Task::column<"node_id">() == nodeId && Task::column<"task_type">() == service::message::edge::kIoTaskType &&
        Task::column<"status">() != std::string_view("succeeded") && Task::column<"status">() != std::string_view("failed") && controls;
    if (co_await transaction.repository<Task>().exists(pending)) {
        co_return service::common::err(16009, "该 IO 通道存在未完成的节点控制，请等待结果", 409);
    }
    ruvia::db_find_options occupied;
    occupied.where_ = Binding::column<"node_id">() == nodeId && Binding::column<"channel">().in(outputs) && Binding::column<"device_id">() != deviceId;
    ruvia::db_find_options shared;
    shared.where_ = Source::column<"node_id">() == nodeId && Source::column<"protocol_config_id">() == schemeId && Source::column<"device_id">() != deviceId;
    if (co_await transaction.repository<Binding>().exists(occupied) || co_await transaction.repository<Source>().exists(shared)) {
        co_return service::common::err(16009, "方案中的输出通道已被同节点的其他设备使用", 409);
    }
    co_return service::common::Result<void>{};
}

} // namespace service::protocol
