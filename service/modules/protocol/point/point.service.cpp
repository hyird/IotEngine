#include "service/modules/protocol/point/point.service.h"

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
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/protocol/config/fields.internal.h"
#include "service/modules/protocol/config/write.internal.h"
#include "service/modules/protocol/protocol.tables.entity.h"
#include "service/utils/json.h"

namespace service::protocol {

namespace {

std::string hidePoint(const ruvia::json_value& previous, std::string_view pointId) {
    std::string visibility = "{";
    if (const auto existingVisibility = previous.get<ruvia::json_value>("pointVisibility").take_value()) {
        if (!existingVisibility->is_object()) {
            throw std::runtime_error("invalid stored point visibility");
        }
        (void)existingVisibility->for_each_field([&](std::string_view key, const ruvia::json_value& value) {
            if (visibility.size() > 1) {
                visibility += ',';
            }
            visibility += service::utils::jsonQuoted(key) + ':';
            visibility += value.view();
            return true;
        });
    }
    if (visibility.size() > 1) {
        visibility += ',';
    }
    visibility += service::utils::jsonQuoted(pointId) + ":false}";
    return visibility;
}

std::string appendPoint(const ruvia::json_value& previous, const ruvia::json_value& points, std::string_view pointId, const CreateDlt645PointBody& body) {
    std::string pointArray = "[";
    (void)points.for_each_element([&](const ruvia::json_value& point) {
        if (pointArray.size() > 1) {
            pointArray += ',';
        }
        pointArray += point.view();
        return true;
    });
    if (pointArray.size() > 1) {
        pointArray += ',';
    }
    const auto request = ruvia::json_value(body);
    pointArray += "{\"id\":" + service::utils::jsonQuoted(pointId);
    (void)request.for_each_field([&](std::string_view key, const ruvia::json_value& value) {
        if (key != "visible") {
            pointArray += ',' + service::utils::jsonQuoted(key) + ':';
            pointArray += value.view();
        }
        return true;
    });
    pointArray += "}]";
    internal::ConfigFields fields;
    fields.overlay(previous);
    fields.values["points"] = pointArray;
    std::string visibility;
    if (!body.get<"visible">()) {
        visibility = hidePoint(previous, pointId);
        fields.values["pointVisibility"] = visibility;
    }
    return fields.json();
}

} // namespace

ruvia::task<void> ProtocolPointService::createDlt645Point(service::middleware::RequestContext& c, std::string_view id, const CreateDlt645PointBody& body) {
    (void)co_await internal::ownedProtocol(c, id);
    const auto events = co_await db(c).in_transaction([&c, id, &body](ruvia::db_transaction& transaction) -> ruvia::task<std::vector<std::string>> {
        const auto configuration = co_await internal::lockConfig(transaction, id);
        if (configuration.get<"protocol">() != "DLT645") {
            service::common::fail(16004, "此点位接口仅支持 DL/T645", 400);
        }
        const auto previous = std::move(ruvia::json_value::parse(configuration.get<"config">())).value();

        const auto points = previous.get<ruvia::json_value>("points").take_value();
        if (!points || !points->is_array()) {
            throw std::runtime_error("invalid stored protocol points");
        }
        const auto pointId = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
        const auto merged = appendPoint(previous, *points, pointId, body);
        const auto parsed = std::move(ruvia::json_value::parse(merged)).value();
        internal::validateNewConfig(c, "DLT645", parsed);
        const ruvia::db_assignment configurationChanges[]{
            entities::ProtocolConfigEntity::column<"config">().set(ruvia::db_expr::value(merged).cast(ruvia::db_data_type::jsonb)),
            entities::ProtocolConfigEntity::column<"updated_at">().set_now()
        };
        co_return co_await internal::stageUpdate(c, transaction, id, configurationChanges);
    });
    co_await internal::publishUpdate(c, id, events);
}

} // namespace service::protocol
