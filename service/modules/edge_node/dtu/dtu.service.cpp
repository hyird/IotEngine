#include "service/modules/edge_node/dtu/dtu.service.h"

#include <algorithm>
#include <array>
#include <cctype>
#include <cstdint>
#include <edge.pb.h>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/edge/snapshot.port.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/entities/edge_node.entity.h"
#include "service/entities/link.entity.h"
#include "service/infra/database/commit.h"
#include "service/modules/edge_node/access/access.service.h"
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/edge_node/expression.internal.h"

namespace service::edge_node {

namespace module_pb = ::iot::edge::v1;

using Type = ruvia::db_data_type;

namespace {

ruvia::task<service::common::Result<void>> lockDtuNode(ruvia::db_transaction& transaction, std::string_view nodeId, bool saving) {
    using Node = service::entities::EdgeNodeEntity;
    auto node = transaction.repository<Node>().query_builder();
    node.select({ Node::column<"enrollment_status">().select(), { "capability", booleanText(ruvia::pg_expr::json_get_text(Node::column<"capability">().to_expr(), "dtu")) } })
        .where(Node::column<"id">() == nodeId)
        .lock({ .mode_ = ruvia::db_row_lock::update });
    const auto locked = co_await node.get_first<entities::NodeCapability>();
    if (!locked) {
        co_return service::common::err(17001, "边缘节点不存在", 404);
    }
    if (saving && locked->get<"enrollment_status">() != "approved") {
        co_return service::common::err(17002, "边缘节点尚未批准注册", 409);
    }
    if (saving && !locked->get<"capability">()) {
        co_return service::common::err(17004, "DTU 透传不可用", 409);
    }
    co_return service::common::Result<void>{};
}

// 与边缘采集通道共用节点锁。停用的通道不占用串口和监听端口。
ruvia::task<service::common::Result<void>> checkAcquisition(ruvia::db_transaction& transaction, std::string_view nodeId, const module_pb::DtuConfig& config) {
    if (!config.enabled() || config.south_mode() == module_pb::LINK_MODE_TCP_CLIENT) {
        co_return service::common::Result<void>{};
    }
    using Link = service::entities::LinkEntity;
    const auto endpoint = ruvia::pg_column<Link, "endpoint">();
    auto links = transaction.repository<Link>().query_builder();
    links.where(Link::column<"edge_node_id">() == nodeId && Link::column<"deleted_at">().is_null() && Link::column<"status">() == "enabled");
    if (config.south_mode() == module_pb::LINK_MODE_SERIAL) {
        links.and_where(endpoint.json_text_equals("transport", "serial") && endpoint.json_text_equals("interface", config.serial().channel()));
    } else {
        links.and_where(endpoint.json_text_equals("mode", "TCP Server") && endpoint.json_text_equals("port", std::to_string(config.south_port())));
    }
    if (co_await links.get_exists()) {
        co_return service::common::err(17006, "该南向串口或监听端口已被采集通道占用", 409);
    }
    co_return service::common::Result<void>{};
}

} // namespace

ruvia::task<service::common::Result<DtuChannelsDto>> DtuService::dtuChannels(service::middleware::RequestContext& c, std::string_view nodeId) {
    if (auto access = co_await EdgeAccessService::requireNodeAccess(c, nodeId, "read"); !access) {
        co_return service::common::err(std::move(access.error()));
    }
    auto nodeBuilder = db(c).repository<service::entities::EdgeNodeEntity>().query_builder();
    nodeBuilder.select({ { "capability", booleanText(ruvia::pg_expr::json_get_text(ruvia::db_expr::column(service::entities::EdgeNodeEntity::column_name<"capability">()), "dtu")) } }).where(ruvia::db_expr::column(service::entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid));
    const auto supported = co_await nodeBuilder.get_scalar<bool>();
    if (!supported) {
        co_return service::common::err(17001, "边缘节点不存在", 404);
    }
    auto queryBuilder = db(c).repository<service::entities::EdgeDtuEntity>().query_builder();
    const auto mergedChannel = ruvia::pg_expr::jsonb_set(
                                   ruvia::db_expr::column(service::entities::EdgeDtuEntity::column_name<"config">()),
                                   { "status" },
                                   ruvia::db_expr::column(service::entities::EdgeDtuEntity::column_name<"status">())
    )
                                   .cast(Type::text);
    queryBuilder.select({ { "channel", mergedChannel } }).where(ruvia::db_expr::column(service::entities::EdgeDtuEntity::column_name<"node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid)).order_by(ruvia::db_expr::column(service::entities::EdgeDtuEntity::column_name<"channel_id">()));
    auto rows = co_await queryBuilder.get_scalars<std::string>();
    ruvia::model_array<ruvia::json_value> channels;
    channels.reserve(rows.size());
    for (auto& channel : rows) {
        channels.push_back(ruvia::json_value::parse(std::move(channel)).value());
    }
    DtuChannelsDto result;
    result.set<"supported">(*supported).set<"channels">(std::move(channels));
    co_return result;
}

ruvia::task<service::common::Result<void>> DtuService::saveDtuChannel(service::middleware::RequestContext& c, std::string_view nodeId, const DtuChannelBody& body) {
    if (auto access = co_await EdgeAccessService::requireNodeAccess(c, nodeId, "write"); !access) {
        co_return service::common::err(std::move(access.error()));
    }
    const auto stringValue = [](const auto& value, std::string_view fallback) {
        return value ? value->view() : fallback;
    };
    module_pb::DtuConfig config;
    const auto channel = ruvia::uuid::try_parse(body.get<"channelId">().view()).value();
    const auto channelId = channel.to_string();
    config.set_channel_id(channel.bytes().data(), channel.bytes().size());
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
            co_return service::common::err(17003, "串口参数无效", 400);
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
            co_return service::common::err(17003, "请输入南向地址和端口", 400);
        }
        config.set_south_mode(mode == "tcp_server" ? module_pb::LINK_MODE_TCP_SERVER : module_pb::LINK_MODE_TCP_CLIENT);
        config.set_south_host(host.data(), host.size());
        config.set_south_port(static_cast<std::uint32_t>(*body.get<"southPort">()));
    }
    const auto decodePacket = [](std::string_view hex) -> service::common::Result<std::string> {
        if (hex.size() > 512 || hex.size() % 2) {
            return service::common::err(17003, "报文 HEX 必须为完整字节且不超过 256 字节", 400);
        }
        std::string packet(hex.size() / 2, '\0');
        if (!ruvia::decode_hex(hex, std::as_writable_bytes(std::span(packet)))) {
            return service::common::err(17003, "报文 HEX 无效", 400);
        }
        return packet;
    };
    auto registration = decodePacket(stringValue(body.get<"registrationHex">(), ""));
    if (!registration) {
        co_return service::common::err(std::move(registration.error()));
    }
    auto heartbeat = decodePacket(stringValue(body.get<"heartbeatHex">(), ""));
    if (!heartbeat) {
        co_return service::common::err(std::move(heartbeat.error()));
    }
    config.set_registration(std::move(*registration));
    config.set_heartbeat(std::move(*heartbeat));
    const auto heartbeatInterval = body.get<"heartbeatIntervalSec">().value_or(0);
    if (heartbeatInterval < 0 || heartbeatInterval > 86400 || (heartbeatInterval && config.heartbeat().empty())) {
        co_return service::common::err(17003, "心跳间隔应为 0～86400 秒，启用时须填写心跳包", 400);
    }
    config.set_heartbeat_interval_sec(static_cast<std::uint32_t>(heartbeatInterval));
    const auto validHost = [](std::string_view host) {
        return !host.empty() && std::ranges::all_of(host, [](unsigned char value) {
            return std::isalnum(value) || value == '.' || value == '-' || value == '_' || value == ':' || value == '%';
        });
    };
    if (!validHost(config.north_host()) || (mode != "serial" && !validHost(config.south_host()))) {
        co_return service::common::err(17003, "地址只能填写域名或 IP，不能包含空白、URL 或控制字符", 400);
    }
    std::string wire;
    if (!config.SerializeToString(&wire)) {
        co_return service::common::err(17010, "透传配置编码失败", 500);
    }
    const auto encoded = ruvia::encode_lower_hex(wire);
    auto eventId = co_await infra::database::commitAndNotify(infra::database::onRow<service::entities::EdgeNodeEntity>(c, nodeId), [&c, nodeId, &channelId, &config, mode, &body, &encoded](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<std::string>> {
        if (auto locked = co_await lockDtuNode(transaction, nodeId, true); !locked) {
            co_return service::common::err(std::move(locked.error()));
        }
        if (auto acq = co_await checkAcquisition(transaction, nodeId, config); !acq) {
            co_return service::common::err(std::move(acq.error()));
        }
        auto existingBuilder = transaction.repository<service::entities::EdgeDtuEntity>().query_builder();
        existingBuilder.select({ { "channel_id", ruvia::db_expr::column(service::entities::EdgeDtuEntity::column_name<"channel_id">()).cast(Type::text) }, service::entities::EdgeDtuEntity::column<"wire_hex">().select() }).where(ruvia::db_expr::column(service::entities::EdgeDtuEntity::column_name<"node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid));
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
                co_return service::common::err(17010, "已存透传配置无法解析", 500);
            }
            if (!other.enabled() || other.south_mode() != config.south_mode()) {
                continue;
            }
            if ((mode == "serial" && other.serial().channel() == config.serial().channel()) ||
                (mode == "tcp_server" && other.south_port() == config.south_port())) {
                co_return service::common::err(17006, "该南向串口或监听端口已被另一个透传通道占用", 409);
            }
        }
        if (!found && rows.size() >= 8) {
            co_return service::common::err(17006, "每个节点最多 8 个透传通道", 409);
        }
        const std::array<std::string_view, 4> saveColumns{ service::entities::EdgeDtuEntity::column_name<"node_id">(), service::entities::EdgeDtuEntity::column_name<"channel_id">(), service::entities::EdgeDtuEntity::column_name<"config">(), service::entities::EdgeDtuEntity::column_name<"wire_hex">() };
        auto saveBuilder = transaction.repository<service::entities::EdgeDtuEntity>().insert_builder();
        ruvia::db_values_builder saveValues(saveColumns);
        const auto serializedConfig = [&] {
            if (channelId == body.get<"channelId">().view()) {
                return ruvia::to_json(body);
            }
            auto canonical = body.clone();
            canonical.set<"channelId">(channelId);
            return ruvia::to_json(canonical);
        }();
        saveValues.row({ ruvia::db_expr::value(nodeId).cast(Type::uuid), ruvia::db_expr::value(channelId).cast(Type::uuid), ruvia::db_expr::value(serializedConfig).cast(Type::jsonb), ruvia::db_expr::value(encoded) });
        const std::array<ruvia::borrowed_text, 2> keys{ { service::entities::EdgeDtuEntity::column_name<"node_id">(), service::entities::EdgeDtuEntity::column_name<"channel_id">() } };

        const std::array<ruvia::db_assignment, 3> conflictUpdates2{ { service::entities::EdgeDtuEntity::column<"config">().set_excluded(), service::entities::EdgeDtuEntity::column<"wire_hex">().set_excluded(), service::entities::EdgeDtuEntity::column<"status">().set(ruvia::db_expr::value("{}").cast(Type::jsonb)) } };
        saveBuilder.insert_from(saveColumns, saveValues.query()).on_conflict(ruvia::db_do_update{ ruvia::db_conflict_columns(keys), { .update_set_ = conflictUpdates2 } });
        (void)co_await saveBuilder.execute();
        co_return co_await service::common::stageEdgeSnapshot(c, transaction, nodeId, c.userId);
    },
                                                             [&](const std::string&) {
                                                                 common::outboxReady(c);
                                                                 common::changed(c, message::live::topic::kEdgeDtu, nodeId);
                                                             });
    if (!eventId) {
        co_return service::common::err(std::move(eventId.error()));
    }
    bool dispatchFailed = false;
    try {
        if (const auto queued = co_await service::common::queueEdgeSnapshot(c, *eventId); !queued) {
            dispatchFailed = true;
        }
    } catch (...) {
        dispatchFailed = true;
    }
    if (dispatchFailed) {
        co_return service::common::err(17005, "配置已保存，下发未成功，请点击同步配置重试", 502);
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> DtuService::deleteDtuChannel(service::middleware::RequestContext& c, std::string_view nodeId, std::string_view channelId) {
    if (auto access = co_await EdgeAccessService::requireNodeAccess(c, nodeId, "write"); !access) {
        co_return service::common::err(std::move(access.error()));
    }
    auto eventId = co_await infra::database::commitAndNotify(infra::database::onRow<service::entities::EdgeNodeEntity>(c, nodeId), [&c, nodeId, channelId](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<std::string>> {
        if (auto locked = co_await lockDtuNode(transaction, nodeId, false); !locked) {
            co_return service::common::err(std::move(locked.error()));
        }
        auto queryBuilder = transaction.repository<service::entities::EdgeDtuEntity>().delete_builder();
        queryBuilder.where(ruvia::db_expr::column(service::entities::EdgeDtuEntity::column_name<"node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid)).and_where(ruvia::db_expr::column(service::entities::EdgeDtuEntity::column_name<"channel_id">()) == ruvia::db_expr::value(channelId).cast(Type::uuid));
        if ((co_await queryBuilder.execute()).affected_rows() == 0) {
            co_return std::string{};
        }
        co_return co_await service::common::stageEdgeSnapshot(c, transaction, nodeId, c.userId);
    },
                                                             [&](const std::string& event) {
                                                                 if (!event.empty()) {
                                                                     common::outboxReady(c);
                                                                     common::changed(c, message::live::topic::kEdgeDtu, nodeId);
                                                                 }
                                                             });
    if (!eventId) {
        co_return service::common::err(std::move(eventId.error()));
    }
    if (eventId->empty()) {
        co_return service::common::Result<void>{};
    }
    bool dispatchFailed = false;
    try {
        if (const auto queued = co_await service::common::queueEdgeSnapshot(c, *eventId); !queued) {
            dispatchFailed = true;
        }
    } catch (...) {
        dispatchFailed = true;
    }
    if (dispatchFailed) {
        co_return service::common::err(17005, "配置已删除，下发未成功，请点击同步配置重试", 502);
    }
    co_return service::common::Result<void>{};
}

} // namespace service::edge_node
