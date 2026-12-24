#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/model_containers.h>
#include <ruvia/model_schema.h>

namespace service::collector::mqtt {

// 日志按 Broker + Client ID 持久化，绑定和连接标识借用当前协议会话。
struct SessionIdentity {
    std::string_view brokerIdentity, binding, connectionId;
};

// 空值删除字段；新 CONNACK 替换整个旧代次。
using SessionFields = std::map<std::string, std::string, std::less<>>;

struct SessionChanges {
    bool reset = false;
    SessionFields fields;

    [[nodiscard]] bool empty() const noexcept { return !reset && fields.empty(); }
};

RUVIA_MODEL(SavedDelivery, RUVIA_REQUIRED_FIELD(digest, ruvia::model_string), RUVIA_REQUIRED_FIELD(seed, ruvia::model_string), RUVIA_REQUIRED_FIELD(time, std::int64_t), RUVIA_REQUIRED_FIELD(complete, bool));

RUVIA_MODEL(Connection, RUVIA_REQUIRED_FIELD(clientId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(username, ruvia::model_string), RUVIA_OPTIONAL_FIELD(password, ruvia::model_string), RUVIA_OPTIONAL_FIELD(keepAliveSeconds, std::int64_t));
RUVIA_MODEL(ValueMapping, RUVIA_REQUIRED_FIELD(input, ruvia::model_string), RUVIA_REQUIRED_FIELD(output, ruvia::model_string));
RUVIA_MODEL(Point, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(name, ruvia::model_string), RUVIA_REQUIRED_FIELD(field, ruvia::model_string), RUVIA_REQUIRED_FIELD(dataType, ruvia::model_string), RUVIA_OPTIONAL_FIELD(unit, ruvia::model_string), RUVIA_OPTIONAL_FIELD(writable, bool), RUVIA_OPTIONAL_FIELD(enumValues, ruvia::model_array<ValueMapping>));
RUVIA_MODEL(CommandResponse, RUVIA_REQUIRED_FIELD(topic, ruvia::model_string), RUVIA_REQUIRED_FIELD(matchFields, ruvia::model_array<ruvia::model_string>), RUVIA_REQUIRED_FIELD(codeField, ruvia::model_string), RUVIA_REQUIRED_FIELD(successCode, std::int64_t), RUVIA_OPTIONAL_FIELD(timeoutMs, std::int64_t));
RUVIA_MODEL(CommandMessage, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(name, ruvia::model_string), RUVIA_REQUIRED_FIELD(topic, ruvia::model_string), RUVIA_REQUIRED_FIELD_NAME("template", templateText, ruvia::model_string), RUVIA_REQUIRED_FIELD(requiredPointIds, ruvia::model_array<ruvia::model_string>), RUVIA_OPTIONAL_FIELD(response, CommandResponse));
RUVIA_MODEL(Config, RUVIA_REQUIRED_FIELD(identityProperty, ruvia::model_string), RUVIA_OPTIONAL_FIELD(topic, ruvia::model_string), RUVIA_OPTIONAL_FIELD(recordsPath, ruvia::model_string), RUVIA_OPTIONAL_FIELD(deviceCodeField, ruvia::model_string), RUVIA_OPTIONAL_FIELD(identitySource, ruvia::model_string), RUVIA_OPTIONAL_FIELD(topicDeviceSegment, std::int64_t), RUVIA_OPTIONAL_FIELD(payloadFormat, ruvia::model_string), RUVIA_OPTIONAL_FIELD(delimiter, ruvia::model_string), RUVIA_OPTIONAL_FIELD(recordDelimiter, ruvia::model_string), RUVIA_OPTIONAL_FIELD(recordLength, std::int64_t), RUVIA_OPTIONAL_FIELD(timeField, ruvia::model_string), RUVIA_OPTIONAL_FIELD(timeSource, ruvia::model_string), RUVIA_OPTIONAL_FIELD(timeFormat, ruvia::model_string), RUVIA_OPTIONAL_FIELD(reportTemplate, ruvia::model_string), RUVIA_OPTIONAL_FIELD(commandTopic, ruvia::model_string), RUVIA_OPTIONAL_FIELD(commandTemplate, ruvia::model_string), RUVIA_OPTIONAL_FIELD(commands, ruvia::model_array<CommandMessage>), RUVIA_OPTIONAL_FIELD(qos, std::int64_t), RUVIA_REQUIRED_FIELD(points, ruvia::model_array<Point>));

} // namespace service::collector::mqtt
