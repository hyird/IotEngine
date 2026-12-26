#include "service/modules/device/external_io/external_io.service.h"

#include <algorithm>
#include <array>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>

#include "service/common/database/expression.h"
#include "service/common/edge/edge.message.h"
#include "service/common/http/http.h"
#include "service/entities/device.entity.h"
#include "service/entities/edge_node.entity.h"
#include "service/entities/link.entity.h"
#include "service/entities/protocol.entity.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/protocol/derived/derived.service.h"
#include "service/modules/protocol/external_io/external_io.service.h"
#include "service/modules/protocol/protocol.types.h"

namespace service::device {

namespace sql = service::common::database;

template <typename Executor>
ruvia::task<std::optional<DeviceExternalIoBody>> DeviceExternalIoService::load(ruvia::db_repository<service::entities::ExternalIoSourceEntity, Executor> sources, std::string_view id) {
    using Source = service::entities::ExternalIoSourceEntity;
    auto builder = sources.query_builder();
    builder.select({ { "protocol_config_id", sql::text(Source::column<"protocol_config_id">().to_expr()) }, Source::column<"derived_config">().select() })
        .where(Source::column<"device_id">() == id);
    std::optional<Source> source = co_await builder.get_first();
    if (!source) {
        co_return std::nullopt;
    }
    DeviceExternalIoBody result{};
    result.set<"protocolConfigId">(std::move(*source).take<"protocol_config_id">());
    auto derived = ruvia::parse_json<service::protocol::DerivedPointsConfig>(source->get<"derived_config">()).value();
    if (derived.get<"derivedPoints">()) {
        result.set<"derivedPoints">(*std::move(derived).take<"derivedPoints">());
    }
    co_return result;
}

template ruvia::task<std::optional<DeviceExternalIoBody>> DeviceExternalIoService::load(ruvia::db_repository<service::entities::ExternalIoSourceEntity>, std::string_view);
template ruvia::task<std::optional<DeviceExternalIoBody>> DeviceExternalIoService::load(ruvia::db_repository<service::entities::ExternalIoSourceEntity, ruvia::db_transaction_operations>, std::string_view);

ruvia::task<void> DeviceExternalIoService::clear(ruvia::db_transaction& transaction, std::string_view id) {
    using Source = service::entities::ExternalIoSourceEntity;
    auto builder = transaction.repository<Source>().delete_builder();
    builder.where(Source::column<"device_id">() == id);
    (void)co_await builder.execute();
}

ruvia::task<service::common::Result<void>> DeviceExternalIoService::save(const common::DerivedPointPort& rules, ruvia::db_transaction& transaction, std::string_view id, std::string_view linkId, std::string_view primaryModelId, const DeviceExternalIoBody& input) {
    using Link = service::entities::LinkEntity;
    using Node = service::entities::EdgeNodeEntity;
    using Model = service::entities::ProtocolConfigEntity;
    using Source = service::entities::ExternalIoSourceEntity;
    auto builder = transaction.repository<Link>().query_builder("l");
    builder.select({ { "node", sql::text(Link::column<"edge_node_id">("l").to_expr()) }, Node::column<"capability">("n").select(), Node::column<"model">("n").select() })
        .join<Node>(ruvia::db_join_type::inner, "n", Node::column<"id">("n") == Link::column<"edge_node_id">("l"))
        .where((Link::column<"id">("l").to_expr() == sql::uuid(linkId)) && (Link::column<"execution">("l") == "edge") && (Node::column<"enrollment_status">("n") == "approved"))
        .lock({ .mode_ = ruvia::db_row_lock::share });
    const auto node = co_await builder.get_first<entities::ExternalIoNode>();
    if (!node) {
        co_return service::common::err(18002, "外部 IO 必须与设备采集链路属于同一边缘节点", 400);
    }
    const auto& nodeId = node->get<"node">();
    const auto capability = ruvia::parse_json<message::edge::ExternalIoNodeCapability>(node->get<"capability">());
    if (!capability || !capability->get<"externalIo">().get<"supported">()) {
        co_return service::common::err(18002, "该边缘节点固件未声明外部 IO 能力，请先升级固件", 400);
    }
    auto modelsBuilder = transaction.repository<Model>().query_builder();
    const auto ioModelId = ruvia::uuid::try_parse(input.get<"protocolConfigId">().view()).value().to_string();
    const auto primaryId = ruvia::uuid::try_parse(primaryModelId).value().to_string();
    modelsBuilder.select({ { "id", sql::text(Model::column<"id">().to_expr()) }, Model::column<"protocol">().select(), Model::column<"config">().select() })
        .where(((Model::column<"id">() == primaryModelId) || (Model::column<"id">() == std::string_view(ioModelId))) && Model::column<"deleted_at">().is_null() && (Model::column<"enabled">() == true))
        .lock({ .mode_ = ruvia::db_row_lock::share });
    std::string primaryConfig = primaryId == ioModelId ? "{}" : "", ioConfig;
    for (auto& row : co_await modelsBuilder.get_many()) {
        if (row.get<"id">() == ioModelId && row.get<"protocol">() == "ExternalIO") {
            ioConfig = std::move(row).take<"config">();
        } else if (row.get<"id">() == primaryId) {
            primaryConfig = std::move(row).take<"config">();
        }
    }
    if (primaryConfig.empty() || ioConfig.empty()) {
        co_return service::common::err(18002, "采集协议或外部 IO 配置不存在或未启用", 400);
    }
    if (primaryId == ioModelId) {
        const auto& protocols = capability->get<"protocols">();
        if (!protocols || std::ranges::none_of(*protocols, [](const auto& protocol) {
                return protocol.view() == "ExternalIO";
            })) {
            co_return service::common::err(18002, "节点固件不支持独立外部 IO，请先升级固件", 400);
        }
    }
    const std::array sources{ ruvia::json_value::parse(std::move(primaryConfig)).value(), ruvia::json_value::parse(std::move(ioConfig)).value() };
    const auto io = ruvia::from_json<service::protocol::ExternalIoConfig>(sources[1]).value();
    if (auto valid = service::protocol::ProtocolExternalIoService::validateExternalIoCapability(io, node->get<"model">(), capability->get<"externalIo">()); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    if (auto valid = co_await service::protocol::ProtocolExternalIoService::requireExternalIoOutputs(transaction, nodeId, id, ioModelId, io); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    service::protocol::DerivedPointsConfig derived{};
    if (input.get<"derivedPoints">()) {
        derived.set<"derivedPoints">(*input.get<"derivedPoints">());
    }
    auto derivedValue = ruvia::json_value::from(derived);
    if (auto valid = service::protocol::ProtocolDerivedService::validateDerivedPoints(rules, derivedValue, sources); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    Source source;
    source.set<"device_id">(id).set<"link_id">(linkId).set<"node_id">(nodeId).set<"protocol_config_id">(ioModelId).set<"derived_config">(std::move(derivedValue).take_string());
    (void)co_await transaction.repository<Source>().insert(source);
    co_return service::common::Result<void>{};
}

} // namespace service::device
