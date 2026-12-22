#include "service/modules/protocol/external_io/external_io.service.h"

#include <algorithm>
#include <cctype>
#include <functional>
#include <set>
#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/decimal_text.h>

#include "service/common/edge/edge.message.h"
#include "service/common/http/http.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/protocol/validation/model.internal.h"
#include "service/utils/json.h"

namespace service::protocol {

namespace {

std::string_view externalIoModel(const ExternalIoConfig& config) {
    const auto& model = config.get<"edgeNodeModel">();
    return model ? model->view() : kLegacyExternalIoModel;
}

} // namespace

std::string ProtocolExternalIoService::externalIoConfigJson(std::string_view text) {
    const auto config = std::move(ruvia::json_value::parse(text)).value();
    if (config.get<ruvia::model_string>("edgeNodeModel").take_value()) {
        return std::string(text);
    }
    std::string result = "{\"edgeNodeModel\":" + service::utils::jsonQuoted(kLegacyExternalIoModel);
    (void)config.for_each_field([&](std::string_view key, const ruvia::json_value& value) {
        if (key == "edgeNodeModel") {
            return true;
        }
        result += ',' + service::utils::jsonQuoted(key) + ':' + std::string(value.view());
        return true;
    });
    return result + '}';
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

void ProtocolExternalIoService::validateExternalIoCapability(const ExternalIoConfig& model, std::string_view nodeModel, const ruvia::json_value& capability) {
    if (externalIoModel(model) != nodeModel) {
        service::common::fail(16010, "外部 IO 方案的边缘节点型号不匹配", 400);
    }
    const auto io = capability.get<ruvia::json_value>("externalIo").take_value();
    const auto channels = io ? io->get<ruvia::json_value>("channels").take_value() : std::nullopt;
    const auto& points = model.get<"points">();
    if (!io || !static_cast<bool>(io->get<bool>("supported").take_value().value_or(false)) || !channels || !points || points->empty()) {
        service::common::fail(16010, "节点不支持该外部 IO 方案，请检查固件能力和方案点位", 400);
    }
    for (const auto& point : *points) {
        bool supported = false;
        (void)channels->for_each_element([&](const ruvia::json_value& channel) {
            const auto name = channel.get<ruvia::model_string>("channel").take_value();
            const auto kind = channel.get<ruvia::model_string>("kind").take_value();
            if (name && kind && name->view() == point.get<"channel">().view() && kind->view() == point.get<"kind">().view()) {
                supported = kind->view() != "DO" || static_cast<bool>(channel.get<bool>("controllable").take_value().value_or(false));
            }
            return true;
        });
        if (!supported) {
            service::common::fail(16010, "节点不支持方案中的 IO 通道或输出控制能力", 400);
        }
    }
}

void ProtocolExternalIoService::validateConfig(const ruvia::json_value& config, bool complete) {
    using internal::fail;
    const auto model = internal::parseConfig<ExternalIoConfig>(config, { { "points", "外部 IO 点位配置无效" } }, "外部 IO 配置无效");
    if (externalIoModel(model) != kLegacyExternalIoModel) {
        fail("不支持该边缘节点型号的外部 IO");
    }
    const auto& points = model.get<"points">();
    if (complete && !points) {
        fail("外部 IO 点位配置无效");
    }
    if (!points) {
        return;
    }
    std::set<std::string, std::less<>> ids, channels;
    for (const auto& point : *points) {
        std::string id(point.get<"id">().view());
        std::ranges::transform(id, id.begin(), [](unsigned char value) {
            return static_cast<char>(std::tolower(value));
        });
        if (id != point.get<"id">().view()) {
            fail("外部 IO 点位标识必须使用小写 UUID");
        }
        if (!ids.insert(std::move(id)).second) {
            fail("外部 IO 点位标识重复");
        }
        const auto kind = point.get<"kind">().view();
        const auto channel = point.get<"channel">().view();
        const auto prefix = kind == "AI" ? "AI" : kind == "DO" ? "do"
                                                               : "di";
        if (!channel.starts_with(prefix) || channel.size() <= 2 ||
            !std::ranges::all_of(channel.substr(2), [](char value) {
                return value >= '0' && value <= '9';
            })) {
            fail("外部 IO 通道与点位类型不匹配");
        }
        if (!channels.emplace(channel).second) {
            fail("外部 IO 通道重复");
        }
        const auto range = std::ranges::find(kEcm30IoChannels, kind, &ExternalIoChannelRange::kind);
        const auto number = ruvia::parse_integer<int>(channel.substr(2));
        if (range == kEcm30IoChannels.end() || !number || *number < 0 || *number >= range->count || channel != std::string(range->prefix) + std::to_string(*number)) {
            fail("该边缘节点型号不支持所选 IO 通道");
        }
        if (const auto& unit = point.get<"unit">(); unit && !unit->view().empty() &&
            (point.get<"kind">().view() != "AI" || (unit->view() != "uA" && unit->view() != "mA"))) {
            fail("AI 单位须为 mA 或旧版 uA，DI 和 DO 不设置单位");
        }
    }
}

ruvia::task<void> ProtocolExternalIoService::validateNodes(ruvia::db_transaction& transaction, const std::vector<std::string>& nodeIds, const ruvia::json_value& config) {
    if (nodeIds.empty()) {
        co_return;
    }
    const auto io = std::move(ruvia::parse_json<ExternalIoConfig>(config.view())).value();
    using Node = service::edge_node::entities::EdgeNodeEntity;
    auto query = transaction.repository<Node>().query_builder();
    query.select({ Node::column<"model">().select(), Node::column<"capability">().select() })
        .where(Node::column<"id">().in(nodeIds));
    const auto fetchedNodes = co_await query.get_many();
    if (fetchedNodes.size() != nodeIds.size()) {
        service::common::fail(16009, "关联边缘节点不存在", 409);
    }
    for (const auto& node : fetchedNodes) {
        validateExternalIoCapability(io, node.get<"model">(), std::move(ruvia::json_value::parse(node.get<"capability">())).value());
    }
}

ruvia::task<void> ProtocolExternalIoService::requireExternalIoOutputs(
    ruvia::db_transaction& transaction,
    std::string_view nodeId,
    std::string_view deviceId,
    std::string_view schemeId,
    const ExternalIoConfig& model
) {
    using Binding = service::device::entities::ExternalIoBindingEntity;
    using Source = service::device::entities::ExternalIoSourceEntity;
    if (!model.get<"points">()) {
        co_return;
    }
    using Task = service::edge_node::entities::EdgeTaskEntity;
    const auto pending = co_await transaction.repository<Task>().find({ .where_ = Task::column<"node_id">() == nodeId && Task::column<"task_type">() == service::message::edge::kIoTaskType && Task::column<"status">() != std::string_view("succeeded") && Task::column<"status">() != std::string_view("failed") });
    for (const auto& task : pending) {
        const auto request = std::move(ruvia::parse_json<service::message::edge::IoTaskRequest>(task.get<"request">())).value();
        for (const auto& point : *model.get<"points">()) {
            if (point.get<"channel">().view() == request.get<"channel">().view()) {
                service::common::fail(16009, "该 IO 通道存在未完成的节点控制，请等待结果", 409);
            }
        }
    }
    for (const auto& point : *model.get<"points">()) {
        if (point.get<"kind">().view() != "DO") {
            continue;
        }
        ruvia::db_find_options occupied;
        occupied.where_ = Binding::column<"node_id">() == nodeId && Binding::column<"channel">() == point.get<"channel">().view() && Binding::column<"device_id">() != deviceId;
        ruvia::db_find_options shared;
        shared.where_ = Source::column<"node_id">() == nodeId && Source::column<"protocol_config_id">() == schemeId && Source::column<"device_id">() != deviceId;
        if (co_await transaction.repository<Binding>().exists(occupied) || co_await transaction.repository<Source>().exists(shared)) {
            service::common::fail(16009, "方案中的输出通道已被同节点的其他设备使用", 409);
        }
    }
}

} // namespace service::protocol
