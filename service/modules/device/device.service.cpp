#include "service/modules/device/device.service.h"

namespace service::device {

ruvia::db_expr DeviceAccessService::accessLevelRank(const ruvia::db_expr& level) {
    using Op = ruvia::db_binary_operator;
    const auto has = [&](std::string_view action) {
        return ruvia::db_expr::binary(level, Op::json_has_key, ruvia::db_expr::value(action));
    };
    return ruvia::db_expr::case_when(
        {
            { has("manage"), sql::integer(4) },
            { ruvia::db_expr::binary(has("control"), Op::or_, has("write")), sql::integer(2) },
            { has("read"), sql::integer(1) },
        },
        sql::integer(0)
    );
}

ruvia::db_expr DeviceAccessService::remoteControlEnabled(const ruvia::db_expr& params) {
    const auto key = sql::text("remote_control");
    const auto hasKey = ruvia::db_expr::binary(params, ruvia::db_binary_operator::json_has_key, key);
    const auto value = ruvia::db_expr::call("lower", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(params, "remote_control"), ruvia::db_expr::value("") }) });
    return ruvia::db_expr::case_when({ { hasKey, ruvia::db_expr::case_when({ { ruvia::db_expr::binary(value, ruvia::db_binary_operator::equal, ruvia::db_expr::value("true")), sql::boolean(true) }, { ruvia::db_expr::binary(value, ruvia::db_binary_operator::equal, ruvia::db_expr::value("t")), sql::boolean(true) }, { ruvia::db_expr::binary(value, ruvia::db_binary_operator::equal, ruvia::db_expr::value("1")), sql::boolean(true) }, { ruvia::db_expr::binary(value, ruvia::db_binary_operator::equal, ruvia::db_expr::value("yes")), sql::boolean(true) }, { ruvia::db_expr::binary(value, ruvia::db_binary_operator::equal, ruvia::db_expr::value("y")), sql::boolean(true) }, { ruvia::db_expr::binary(value, ruvia::db_binary_operator::equal, ruvia::db_expr::value("on")), sql::boolean(true) } }, sql::boolean(false)) } }, sql::boolean(true));
}

DeviceAccessCapabilities DeviceAccessService::capabilities(const DeviceActor& actor, DeviceAccessLevel level, bool remoteControl) {
    const auto rankValue = static_cast<std::int64_t>(level);
    DeviceAccessCapabilities result;
    result.canEdit = actor.canEdit && level == DeviceAccessLevel::owner;
    result.canDelete = actor.canDelete && level == DeviceAccessLevel::owner;
    result.canShare = actor.canShare && level == DeviceAccessLevel::owner;
    result.canCommand = actor.canCommand && remoteControl &&
        rankValue >= rankValueOf(DeviceAccessLevel::operate);
    result.accessLevel = name(level);
    return result;
}

DeviceAccessLevel DeviceAccessService::rank(std::string_view value) {
    const auto parsed =
        service::utils::parseInt64(std::optional<std::string_view>{ value }).value_or(0);
    if (parsed >= rankValueOf(DeviceAccessLevel::owner)) {
        return DeviceAccessLevel::owner;
    }
    if (parsed == rankValueOf(DeviceAccessLevel::operate)) {
        return DeviceAccessLevel::operate;
    }
    if (parsed == rankValueOf(DeviceAccessLevel::view)) {
        return DeviceAccessLevel::view;
    }
    return DeviceAccessLevel::none;
}

ruvia::task<ruvia::boxed_array<ModbusPoint>> DeviceService::modbusPoints(service::middleware::RequestContext& c, std::string_view id) {
    MqttUnreportedPoints unreported;
    const auto device = co_await loadDetail(c, id, &unreported);
    if (str(device.get<"status">()) != "enabled") {
        service::common::fail(18001, "设备不存在或未启用", 404);
    }
    using Operation = std::pair<std::string, std::string>;
    std::map<std::string, std::vector<Operation>, std::less<>> operationsByPoint;
    std::map<std::string, std::string, std::less<>> operationTypeByPoint;
    if (const auto& operations = device.get<"commandOperations">(); device.get<"canCommand">().value_or(false) && operations) {
        for (const auto& operation : *operations) {
            if (const auto& elements = operation.get<"elements">()) {
                for (const auto& element : *elements) {
                    if (const auto& elementId = element.get<"elementId">(); elementId && !elementId->view().empty()) {
                        const Operation item{ str(operation.get<"mqttMessageId">()), str(operation.get<"name">()) };
                        auto& entries = operationsByPoint[std::string(elementId->view())];
                        if (std::ranges::find(entries, item) == entries.end()) {
                            entries.push_back(item);
                        }
                        if (const auto dataType = str(element.get<"dataType">()); !dataType.empty()) {
                            operationTypeByPoint.try_emplace(std::string(elementId->view()), dataType);
                        }
                    }
                }
            }
        }
    }
    ruvia::boxed_array<ModbusPoint> result;
    if (const auto& elements = device.get<"elements">()) {
        for (const auto& element : *elements) {
            const auto pointId = str(element.get<"id">());
            if (pointId.empty() || !element.get<"visible">().value_or(false)) {
                continue;
            }
            const auto mqttPoint = unreported.find(pointId);
            const bool readable = mqttPoint == unreported.end() || mqttPoint->second.first;
            ruvia::boxed_array<ModbusPointOperation> operations;
            if (const auto found = operationsByPoint.find(pointId); found != operationsByPoint.end()) {
                for (const auto& [operationId, name] : found->second) {
                    const bool legacyAllowed = mqttPoint == unreported.end() || mqttPoint->second.second;
                    if (!operationId.empty() || legacyAllowed) {
                        operations.emplace_back().set<"id">(operationId).set<"name">(name);
                    }
                }
            }
            if (!readable && operations.empty()) {
                continue;
            }
            auto dataType = str(element.get<"dataType">());
            if (dataType.empty()) {
                if (const auto found = operationTypeByPoint.find(pointId); found != operationTypeByPoint.end()) {
                    dataType = found->second;
                }
            }
            result.emplace_back()
                .set<"id">(pointId)
                .set<"name">(str(element.get<"name">()))
                .set<"unit">(str(element.get<"unit">()))
                .set<"dataType">(std::move(dataType))
                .set<"readable">(readable)
                .set<"operations">(std::move(operations));
        }
    }
    co_return result;
}

std::int64_t DeviceService::toInt(std::string_view value, std::int64_t fallback) {
    return service::utils::parseInt64(std::optional<std::string_view>{ value })
        .value_or(fallback);
}

std::optional<double> DeviceService::parseDouble(std::string_view value) {
    return service::utils::decimal(service::utils::trim(value));
}

double DeviceService::toDouble(std::string_view value, double fallback) {
    return parseDouble(value).value_or(fallback);
}

ruvia::db_expr DeviceService::sortOrderExpression(const ruvia::db_expr& protocolParams) {
    const auto sortText = ruvia::pg_expr::json_get_text(protocolParams, "sort_order");
    const auto numericSortOrder = ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(ruvia::db_expr::coalesce({ sortText, ruvia::db_expr::value("") }), "^-?[0-9]{1,9}$"), ruvia::db_expr(sortText).cast(ruvia::db_data_type::integer) } });
    return ruvia::db_expr::coalesce({ numericSortOrder, sql::integer(0) });
}

std::vector<std::string> DeviceService::mqttCardPointIds(std::string_view wire, MqttUnreportedPoints* unreported, bool canCommand) {
    const auto config = std::move(ruvia::parse_json<DeviceMqttCardConfiguration>(wire)).take_value();

    std::set<std::string, std::less<>> reported;
    const auto& reports = config.get<"reports">();
    if (reports) {
        for (const auto& report : *reports) {
            for (const auto& field : report.get<"pointFields">()) {
                reported.emplace(field.get<"pointId">().view());
            }
        }
    }
    const auto visible = [&](const DeviceCardPoint& point) {
        if (const auto& visibility = config.get<"pointVisibility">(); visibility) {
            if (const auto overrideValue = visibility->get<bool>(point.get<"id">().view()).take_value()) {
                return static_cast<bool>(*overrideValue);
            }
        }
        return point.get<"visible">().value_or(true);
    };
    std::optional<service::utils::JsonValueTemplate> legacyCommand;
    bool legacyCommandInvalid = false;
    const auto acceptsLegacyCommand = [&](const DeviceCardPoint& point) {
        const auto& topic = config.get<"commandTopic">();
        if (!canCommand || !topic || topic->view().empty()) {
            return false;
        }
        const auto& text = config.get<"commandTemplate">();
        if (!text || text->view().empty()) {
            const auto& field = point.get<"field">();
            return field && !field->view().empty();
        }
        if (legacyCommandInvalid) {
            return false;
        }
        if (!legacyCommand) {
            try {
                using Tokens = service::utils::JsonValueTemplate::Tokens;
                legacyCommand.emplace(text->view(), Tokens{}, Tokens{}, false, 16384, 32, Tokens{ "$point:", "$param:" });
            } catch (const std::exception&) {
                legacyCommandInvalid = true;
                return false;
            }
        }
        const auto& name = point.get<"name">();
        return name && legacyCommand->references("$point:" + std::string(name->view()));
    };
    std::vector<std::string> result;
    for (const auto& point : config.get<"points">()) {
        const bool mapped = reports ? reported.contains(point.get<"id">().view())
                                    : point.get<"field">() && !point.get<"field">()->view().empty();
        if (unreported) {
            unreported->emplace(point.get<"id">().view(), std::pair{ mapped, acceptsLegacyCommand(point) });
        }
        if (mapped && visible(point)) {
            result.emplace_back(point.get<"id">().view());
        }
    }
    if (const auto& derived = config.get<"derivedPoints">(); derived) {
        for (const auto& point : *derived) {
            if (visible(point)) {
                result.emplace_back(point.get<"id">().view());
            }
        }
    }
    return result;
}

std::string DeviceService::redisArrayField(const ruvia::redis_value& value, std::size_t index) {
    if (value.kind() != ruvia::redis_value::kind_type::array) {
        return {};
    }
    const auto entries = value.array();
    if (index >= entries.size() || entries[index].kind() != ruvia::redis_value::kind_type::string) {
        return {};
    }
    return std::string(entries[index].string());
}

std::optional<std::string> DeviceService::jsonString(const ruvia::json_value& object, std::string_view field) {
    const auto value = object.template get<ruvia::string>(field).take_value();
    if (!value) {
        return std::nullopt;
    }
    return std::string(value->view());
}

std::int64_t DeviceService::jsonInt(const ruvia::json_value& object, std::string_view field, std::int64_t fallback) {
    if (const auto value = object.template get<std::int64_t>(field).take_value()) {
        return static_cast<std::int64_t>(*value);
    }
    const auto raw = object.get<ruvia::json_value>(field).take_value();
    if (!raw) {
        return fallback;
    }
    return service::utils::parseInt64(std::optional<std::string_view>{ raw->view() })
        .value_or(fallback);
}

double DeviceService::jsonDouble(const ruvia::json_value& object, std::string_view field, double fallback) {
    const auto raw = object.get<ruvia::json_value>(field).take_value();
    if (!raw) {
        return fallback;
    }
    return toDouble(raw->view(), fallback);
}

std::string DeviceService::packetJson(const std::optional<DevicePacketBody>& packet) {
    if (!packet) {
        return "";
    }
    std::string out = "{\"mode\":";
    out += service::utils::jsonQuoted(packet->template get<"mode">() ? packet->template get<"mode">()->view() : std::string_view("OFF"));
    if (packet->template get<"content">()) {
        out += ",\"content\":";
        out += service::utils::jsonQuoted(packet->template get<"content">()->view());
    }
    out.push_back('}');
    return out;
}

ruvia::task<void> DeviceService::requireEdgeDerivedFunctions(ruvia::db_transaction& transaction, std::string_view id) {
    if (const auto gap = co_await service::protocol::ProtocolService::deviceEdgeDerivedGap(transaction, id)) {
        service::common::fail(18002, gap->message, 400);
    }
}

bool DeviceService::packetEnabled(const std::optional<DevicePacketBody>& packet) {
    return packet && packet->template get<"mode">() && packet->template get<"mode">()->view() != "OFF";
}

std::pair<ruvia::db_expr, ruvia::db_expr> DeviceService::registrationIdentityExpr(const ruvia::db_expr& registration) {
    const auto mode = ruvia::db_expr::call("upper", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(registration, "mode"), ruvia::db_expr::value("OFF") }) });
    const auto content = ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(registration, "content"), ruvia::db_expr::value("") });
    const auto key = ruvia::db_expr::case_when(
        { { ruvia::db_expr::binary(mode, ruvia::db_binary_operator::equal, ruvia::db_expr::value("OFF")), ruvia::db_expr::value("OFF:") },
          { ruvia::db_expr::binary(mode, ruvia::db_binary_operator::equal, ruvia::db_expr::value("HEX")), ruvia::db_expr::binary(sql::text("HEX:"), ruvia::db_binary_operator::concat, ruvia::db_expr::call("upper", { ruvia::db_expr::call("regexp_replace", { content, ruvia::db_expr::value("\\s"), ruvia::db_expr::value(""), ruvia::db_expr::value("g") }) })) } },
        ruvia::db_expr::binary(sql::text("ASCII:"), ruvia::db_binary_operator::concat, content)
    );
    return { mode, key };
}

std::vector<std::string> DeviceService::validIds(const std::vector<std::string>& ids) {
    std::vector<std::string> result;
    result.reserve(ids.size());
    for (const auto& id : ids) {
        if (ruvia::uuid::try_parse(id)) {
            result.push_back(id);
        }
    }
    return result;
}

ruvia::db_expr DeviceService::uuidList(const std::vector<std::string>& ids) {
    std::vector<ruvia::db_expr> values;
    values.reserve(ids.size());
    for (const auto& id : ids) {
        values.push_back(sql::uuid(id));
    }
    return ruvia::db_expr::list(values);
}

std::vector<DeviceShareService::NormalizedShare> DeviceShareService::normalize(const ReplaceDeviceSharesBody& body) {
    std::vector<NormalizedShare> shares;
    shares.reserve(body.template get<"shares">().size());
    std::set<std::string, std::less<>> uniqueSubjects;
    for (const auto& item : body.template get<"shares">()) {
        if (!item.template get<"subjectType">() || !item.template get<"subjectId">() || !item.template get<"accessLevel">()) {
            service::common::fail(18010, "分享对象参数不完整", 400);
        }
        NormalizedShare share{ std::string(item.template get<"subjectType">()->view()),
                               std::string(item.template get<"subjectId">()->view()),
                               std::string(item.template get<"accessLevel">()->view()) };
        if (share.subjectType != "user" && share.subjectType != "department") {
            service::common::fail(18010, "分享对象类型无效", 400);
        }
        if (!ruvia::uuid::try_parse(share.subjectId)) {
            service::common::fail(18010, "分享对象 ID 必须是 UUID", 400);
        }
        if (share.accessLevel != "view" && share.accessLevel != "operate") {
            service::common::fail(18010, "设备访问级别无效", 400);
        }
        if (!uniqueSubjects.emplace(share.subjectType + ":" + share.subjectId).second) {
            service::common::fail(18010, "分享对象不能重复", 400);
        }
        shares.emplace_back(std::move(share));
    }
    return shares;
}

ruvia::task<void> DeviceShareService::validateTargets(ruvia::db_transaction& transaction, const std::vector<NormalizedShare>& shares, std::string_view ownerId) {
    for (const auto& share : shares) {
        if (share.subjectType == "user") {
            if (share.subjectId == ownerId) {
                service::common::fail(18010, "不能向资源所有者重复授权", 400);
            }
            auto targetQueryBuilder = transaction.template repository<service::user::entities::UserEntity>().query_builder();
            targetQueryBuilder.select({ { "value0", sql::integer(1) } }).where((ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"id">()) == sql::uuid(share.subjectId)) && (ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"status">()) == ruvia::db_expr::value("enabled")) && ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"deleted_at">()).is_null()).limit(1);
            const auto target = co_await targetQueryBuilder.get_raw_many();
            if (target.empty()) {
                service::common::fail(18010, "包含不存在或已禁用的用户", 400);
            }
        } else {
            auto targetQueryBuilder = transaction.template repository<service::dept::entities::DeptEntity>().query_builder();
            targetQueryBuilder.select({ { "value0", sql::integer(1) } }).where((ruvia::db_expr::column(service::dept::entities::DeptEntity::column_name<"id">()) == sql::uuid(share.subjectId)) && (ruvia::db_expr::column(service::dept::entities::DeptEntity::column_name<"status">()) == ruvia::db_expr::value("enabled")) && ruvia::db_expr::column(service::dept::entities::DeptEntity::column_name<"deleted_at">()).is_null()).limit(1);
            const auto target = co_await targetQueryBuilder.get_raw_many();
            if (target.empty()) {
                service::common::fail(18010, "包含不存在或已禁用的部门", 400);
            }
        }
    }
}

} // namespace service::device
