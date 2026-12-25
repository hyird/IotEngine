#include "service/modules/protocol/point/point.service.h"

#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>

#include "service/common/http/http.h"
#include "service/common/types/uuid.h"
#include "service/entities/protocol.entity.h"
#include "service/infra/database/commit.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/protocol/config/write.internal.h"

namespace service::protocol {

namespace {

RUVIA_MODEL(StoredDlt645Point, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD(group, ruvia::model_string), RUVIA_OPTIONAL_FIELD(unit, ruvia::model_string), RUVIA_REQUIRED_FIELD(dataType, ruvia::model_string), RUVIA_REQUIRED_FIELD(identifier, ruvia::model_string), RUVIA_REQUIRED_FIELD(length, std::int64_t), RUVIA_REQUIRED_FIELD(digits, std::int64_t), RUVIA_REQUIRED_FIELD(writable, bool));

ruvia::json_value appendPoint(std::string_view previous, std::string_view pointId, const CreateDlt645PointBody& body) {
    auto fields = ruvia::parse_json<ruvia::model_map<ruvia::json_value>>(previous).value();
    auto* stored = fields.find("points");
    auto points = stored ? stored->get<ruvia::model_array<ruvia::json_value>>() : std::nullopt;
    if (!points) {
        throw std::runtime_error("invalid stored protocol points");
    }

    StoredDlt645Point point;
    point.set<"id">(pointId);
    ruvia::visit_model_fields(body, [&](auto descriptor, const auto& slot) {
        constexpr auto field = decltype(descriptor)::source_name;
        if constexpr (field.view() != "visible") {
            if (slot.has_value()) {
                point.set<field>(*slot.value());
            }
        }
    });
    points->emplace_back(point);
    *stored = ruvia::json_value::parse(ruvia::to_json(*points)).value();

    if (!body.get<"visible">()) {
        ruvia::model_map<bool> visibility;
        if (const auto* existing = fields.find("pointVisibility")) {
            auto parsed = existing->get<ruvia::model_map<bool>>();
            if (!parsed) {
                throw std::runtime_error("invalid stored point visibility");
            }
            visibility = std::move(*parsed);
        }
        visibility.insert_or_assign(pointId, false);
        fields.insert_or_assign("pointVisibility", ruvia::json_value::parse(ruvia::to_json(visibility)).value());
    }
    return ruvia::json_value::parse(ruvia::to_json(fields)).value();
}

} // namespace

ruvia::task<service::common::Result<void>> ProtocolPointService::createDlt645Point(service::middleware::RequestContext& c, std::string_view id, const CreateDlt645PointBody& body) {
    if (auto owned = co_await internal::ownedProtocol(c, id); !owned) {
        co_return service::common::err(std::move(owned.error()));
    }
    const auto result = co_await infra::database::commitAndNotify(
        infra::database::onRow<service::entities::ProtocolConfigEntity>(c, id),
        [&c, id, &body](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<internal::Projection>> {
            const auto configuration = co_await internal::lockConfig(transaction, id);
            if (!configuration) {
                co_return service::common::err(configuration.error());
            }
            if (configuration->get<"protocol">() != "DLT645") {
                co_return service::common::err(16004, "此点位接口仅支持 DL/T645", 400);
            }
            const auto pointId = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
            const auto merged = appendPoint(configuration->get<"config">(), pointId, body);
            if (auto valid = internal::validateNewConfig(c, "DLT645", merged); !valid) {
                co_return service::common::err(std::move(valid.error()));
            }
            const ruvia::db_assignment configurationChanges[]{
                service::entities::ProtocolConfigEntity::column<"config">().set(ruvia::db_expr::value(merged.view()).cast(ruvia::db_data_type::jsonb)),
                service::entities::ProtocolConfigEntity::column<"updated_at">().set_now()
            };
            co_return co_await internal::stageUpdate(c, transaction, id, configurationChanges);
        },
        [&](const internal::Projection& projection) {
            projection.notify(c, id);
        }
    );
    if (!result) {
        co_return service::common::err(result.error());
    }
    co_await result->deliver(c, id);
    co_return service::common::Result<void>{};
}

} // namespace service::protocol
