#include "service/modules/protocol/derived/derived.service.h"

#include <functional>
#include <iterator>
#include <set>
#include <stdexcept>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/link/link.tables.entity.h"
#include "service/modules/protocol/protocol.entity.h"
#include "service/modules/protocol/protocol.types.h"
#include "service/modules/protocol/validation/model.internal.h"
#include "service/utils/expression.h"

namespace service::protocol {

using internal::fail;

namespace {

// 写入模型拒绝后，仅投影数组形状以保留原有的字段级错误。
RUVIA_MODEL(DerivedShape, RUVIA_OPTIONAL_FIELD(derivedPoints, ruvia::json_value, RUVIA_NULLABLE));

void validateDerivedPoint(const common::DerivedPointPort& derived, const DerivedPointDefinition& point, std::set<std::string, std::less<>>& ids) {
    const auto& id = point.get<"id">();
    if (!id) {
        fail(kDerivedIdInvalid);
    }
    if (!ids.emplace(id->view()).second) {
        fail("派生点标识无效或重复");
    }
    if (!point.get<"name">()) {
        fail("派生点字段无效: name");
    }
    const auto& kind = point.get<"kind">();
    if (!kind) {
        fail("派生点字段无效: kind");
    }
    const auto& valueType = point.get<"valueType">();
    if (!valueType) {
        fail("派生点字段无效: valueType");
    }
    const auto& dataType = point.get<"dataType">();
    if (dataType && (dataType->view() == "BOOL") != (valueType->view() == "boolean")) {
        fail("派生点数据类型与结果类型不一致");
    }
    if (point.get<"rounding">() && (!dataType || !derived.integerType(dataType->view()))) {
        fail("只有整数派生点可以设置四舍五入或截断");
    }
    const bool formula = kind->view() == "expression";
    const auto& expression = point.get<"expression">();
    if (formula && (!expression || expression->view().empty())) {
        fail("派生点字段无效: expression");
    }
    if (!formula && (point.get<"windowSeconds">().value_or(0) == 0 || valueType->view() != "number")) {
        fail("窗口派生点需要时间窗口和数值结果类型");
    }
    const auto& inputs = point.get<"inputs">();
    if (!inputs) {
        fail("派生点必须绑定输入点");
    }
    std::set<std::string, std::less<>> names;
    try {
        for (const auto& input : *inputs) {
            const auto& alias = input.get<"alias">();
            if (!alias) {
                fail("派生点字段无效: alias");
            }
            if (!input.get<"pointId">()) {
                fail("派生点字段无效: pointId");
            }
            const std::string name(alias->view());
            if (utils::Expression::reservedName(name)) {
                fail("派生点输入变量名不能使用公式保留名: " + name);
            }
            const utils::Expression variable(name);
            if (variable.variables().size() != 1 || variable.variables().front() != name || !names.insert(name).second) {
                fail("派生点输入绑定无效");
            }
        }
        if (formula) {
            const utils::Expression compiled(expression->view());
            for (const auto& name : compiled.variables()) {
                if (!names.contains(name)) {
                    fail("公式包含未绑定变量: " + name);
                }
            }
        } else {
            const auto& source = point.get<"sourceAlias">();
            if (!source || source->view().empty() || source->view().size() > 32) {
                fail("派生点字段无效: sourceAlias");
            }
            if (!names.contains(source->view())) {
                fail("窗口计算的输入点未绑定");
            }
        }
        if (const auto& rules = point.get<"unitRules">()) {
            for (const auto& rule : *rules) {
                const auto& condition = rule.get<"condition">();
                if (!condition) {
                    fail("派生点字段无效: condition");
                }
                const utils::Expression compiled(condition->view());
                for (const auto& name : compiled.variables()) {
                    if (!names.contains(name)) {
                        fail("单位条件包含未绑定变量: " + name);
                    }
                }
            }
        }
    } catch (const std::invalid_argument& error) {
        fail(error.what());
    }
    const bool conditional = point.get<"unitMode">() && point.get<"unitMode">()->view() == "conditional";
    const bool ruled = point.get<"unitRules">() && !point.get<"unitRules">()->empty();
    if (conditional != ruled) {
        fail("条件单位必须设置规则，固定单位不得保留条件");
    }
}

ruvia::task<ruvia::entity_rows<entities::EdgeDerivedDevice>> edgeDerivedDevices(ruvia::db_transaction& transaction, std::string_view deviceId, std::string_view configId) {
    using Device = service::device::entities::DeviceEntity;
    using Source = service::device::entities::ExternalIoSourceEntity;
    using Link = service::link::entities::LinkEntity;
    using Node = service::edge_node::entities::EdgeNodeEntity;
    using Model = entities::ProtocolConfigEntity;
    using service::common::database::text;
    using service::common::database::uuid;
    auto builder = transaction.template repository<Device>().query_builder("d");
    builder.select({ Device::column<"name">("d").as("device"), { "node", ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(Node::column<"name">("n").to_expr(), ruvia::db_expr::value("")), Node::column<"imei">("n").to_expr() }) }, Node::column<"capability">("n").select(), { "primary_id", text(Device::column<"protocol_config_id">("d").to_expr()) }, Model::column<"config">("p").as("primary_config"), { "io_id", text(Source::column<"protocol_config_id">("s").to_expr()) }, Model::column<"config">("i").as("io_config"), Source::column<"derived_config">("s").as("derived") })
        .template join<Link>(ruvia::db_join_type::inner, "l", Link::column<"id">("l") == Device::column<"link_id">("d"))
        .template join<Node>(ruvia::db_join_type::inner, "n", Node::column<"id">("n") == Link::column<"edge_node_id">("l"))
        .template join<Model>(ruvia::db_join_type::inner, "p", Model::column<"id">("p") == Device::column<"protocol_config_id">("d"))
        .template join<Source>(ruvia::db_join_type::left, "s", Source::column<"device_id">("s") == Device::column<"id">("d"))
        .template join<Model>(ruvia::db_join_type::left, "i", Model::column<"id">("i") == Source::column<"protocol_config_id">("s"))
        .where(Device::column<"deleted_at">("d").to_expr().is_null())
        .and_where(Link::column<"execution">("l").to_expr() == "edge")
        .and_where(Link::column<"deleted_at">("l").to_expr().is_null())
        .and_where(deviceId.empty() ? ((Device::column<"protocol_config_id">("d").to_expr() == uuid(configId)) || (Source::column<"protocol_config_id">("s").to_expr() == uuid(configId))) : (Device::column<"id">("d").to_expr() == uuid(deviceId)));
    return builder.get_many<entities::EdgeDerivedDevice>();
}

std::optional<ProtocolDerivedService::EdgeDerivedGap> edgeDerivedGap(const common::DerivedPointPort& derived, const entities::EdgeDerivedDevice& row, const std::vector<service::common::DerivedPoint>& points) {
    const auto capability = common::deviceConfigCapability(row.get<"capability">());
    const auto level = common::derivedFunctionLevel(capability);
    const bool outputTypes = capability.get<"derivedOutputTypes">().value_or(false);
    const auto gap = [&](const std::string& reason) {
        return ProtocolDerivedService::EdgeDerivedGap{ level, "设备「" + row.get<"device">() + "」所在边缘节点「" + row.get<"node">() + "」" + reason };
    };
    for (const auto& point : points) {
        if (!outputTypes && derived.extendedOutput(point)) {
            return gap("派生点「" + point.name + "」的输出数据类型需要升级边缘固件至 0.3.89 或更新版本");
        }
        if (level == 0) {
            return gap("固件尚不支持派生点，请升级该节点固件");
        }
        const auto required = derived.requirements(point, level);
        if (required.level > level) {
            return gap("派生点「" + point.name + "」使用的 " + required.names + " 需要公式函数级别 " + std::to_string(required.level) + "，固件仅支持级别 " + std::to_string(level) + "，请升级该节点固件");
        }
    }
    return std::nullopt;
}

} // namespace

bool ProtocolDerivedService::validateDerivedPoints(const common::DerivedPointPort& derived, const ruvia::json_value& config, std::span<const ruvia::json_value> sources) {
    const auto parsed = internal::parseLastValue<DerivedPointsConfig>(config);
    if (!parsed) {
        if (const auto shape = config.get<DerivedShape>(); shape && shape->is_present<"derivedPoints">()) {
            const auto& points = shape->get<"derivedPoints">();
            if (!points || !points->is_array()) {
                fail("derivedPoints 必须是数组");
            }
            if (!points->for_each_element([](const ruvia::json_value& point) {
                    return point.is_object();
                })) {
                fail(kDerivedPointsLimit);
            }
        }
        fail(internal::structureMessage(parsed.error(), { { "pointVisibility", "点位显示设置必须是标识到布尔值的映射" } }, "派生点字段无效"));
    }
    const auto& points = parsed->get<"derivedPoints">();
    if (points) {
        std::set<std::string, std::less<>> ids;
        for (const auto& point : *points) {
            validateDerivedPoint(derived, point, ids);
        }
    }
    bool hasDerivedPoints = false;
    try {
        const auto ordered = derived.order(config, sources);
        if (ordered.size() > 32) {
            fail(kDerivedPointsLimit);
        }
        hasDerivedPoints = !ordered.empty();
    } catch (const service::common::DerivedPointError& error) {
        switch (error.code()) {
            case service::common::DerivedPointErrorCode::malformed:
                fail("派生点字段无效");
            case service::common::DerivedPointErrorCode::duplicateId:
                fail("派生点标识无效或重复");
            case service::common::DerivedPointErrorCode::physicalIdConflict:
                fail("派生点标识不能与采集点重复");
            case service::common::DerivedPointErrorCode::sourceIdConflict:
                fail("不同采集来源的点位标识不能重复");
            case service::common::DerivedPointErrorCode::unknownInput:
                fail("派生点引用的采集点不存在或不是上行点");
            case service::common::DerivedPointErrorCode::cycle:
                fail("派生点存在循环依赖");
        }
        throw;
    }
    if (const auto& visibility = parsed->get<"pointVisibility">(); visibility && !pointVisibilityValid(*visibility)) {
        fail("点位显示设置必须是标识到布尔值的映射");
    }
    return hasDerivedPoints;
}

ruvia::task<std::optional<ProtocolDerivedService::EdgeDerivedGap>> ProtocolDerivedService::deviceEdgeDerivedGap(const common::DerivedPointPort& derived, ruvia::db_transaction& transaction, std::string_view deviceId) {
    const auto rows = co_await edgeDerivedDevices(transaction, deviceId, {});
    for (const auto& row : rows) {
        auto points = derived.decode(std::move(ruvia::json_value::parse(row.get<"primary_config">())).value());
        const auto append = [&](std::string_view config) {
            auto more = derived.decode(std::move(ruvia::json_value::parse(config)).value());
            points.insert(points.end(), std::make_move_iterator(more.begin()), std::make_move_iterator(more.end()));
        };
        if (!row.is_null<"io_id">() && row.get<"io_id">() != row.get<"primary_id">() && !row.is_null<"io_config">()) {
            append(row.get<"io_config">());
        }
        if (!row.is_null<"derived">()) {
            append(row.get<"derived">());
        }
        if (auto gap = edgeDerivedGap(derived, row, points)) {
            co_return gap;
        }
    }
    co_return std::nullopt;
}

ruvia::task<void> ProtocolDerivedService::requireEdgeDerivedFunctions(const common::DerivedPointPort& derived, ruvia::db_transaction& transaction, std::string_view configId, const ruvia::json_value& config) {
    const auto points = derived.decode(config);
    if (points.empty()) {
        co_return;
    }
    const auto rows = co_await edgeDerivedDevices(transaction, {}, configId);
    for (const auto& row : rows) {
        if (const auto gap = edgeDerivedGap(derived, row, points)) {
            if (gap->level == 0) {
                service::common::fail(16009, gap->message, 409);
            }
            service::common::fail(16004, gap->message, 400);
        }
    }
}

} // namespace service::protocol
