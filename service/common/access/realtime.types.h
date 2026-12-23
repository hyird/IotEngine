#pragma once

#include <string_view>

#include <ruvia/model_json.h>

namespace service::message::access {

RUVIA_MODEL(DeviceReference, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(code, ruvia::model_string), RUVIA_REQUIRED_FIELD(name, ruvia::model_string));

inline DeviceReference deviceReference(std::string_view id, std::string_view code, std::string_view name) {
    DeviceReference device;
    device.set<"id">(id).set<"code">(code).set<"name">(name);
    return device;
}

RUVIA_MODEL(RealtimePoint, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD(access, ruvia::model_string), RUVIA_REQUIRED_FIELD(value, ruvia::json_value, RUVIA_NULLABLE), RUVIA_REQUIRED_FIELD(unit, ruvia::model_string), RUVIA_REQUIRED_FIELD(time, ruvia::model_string, RUVIA_NULLABLE));

// 图片上报事件的正文。
RUVIA_MODEL(ReportedImage, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(name, ruvia::model_string), RUVIA_REQUIRED_FIELD(data, ruvia::json_value));

RUVIA_MODEL(RealtimeData, RUVIA_REQUIRED_FIELD(device, DeviceReference), RUVIA_REQUIRED_FIELD(points, ruvia::model_array<RealtimePoint>));

} // namespace service::message::access
