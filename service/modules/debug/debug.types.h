#pragma once

#include <ruvia/model_containers.h>
#include <ruvia/model_schema.h>

namespace service::debug {

RUVIA_MODEL(DebugPacketDto, RUVIA_REQUIRED_FIELD_NAME("acquisition_id", acquisitionId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("device_id", deviceId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(direction, ruvia::model_string), RUVIA_OPTIONAL_FIELD(source, ruvia::model_string), RUVIA_OPTIONAL_FIELD(address, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("edge_node_id", edgeNodeId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("edge_node_name", edgeNodeName, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("payload_hex", payloadHex, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("time_ms", timeMs, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("transport_status", transportStatus, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("response_status", responseStatus, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("parse_status", parseStatus, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("revision", revision, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("reply_to_packet_id", replyToPacketId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(reason, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("parsed_json", parsedJson, ruvia::model_string));
RUVIA_MODEL(DebugAcquisitionDto, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("started_at_ms", startedAtMs, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("finished_at_ms", finishedAtMs, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("last_packet_at_ms", lastPacketAtMs, ruvia::model_string), RUVIA_OPTIONAL_FIELD(state, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("device_id", deviceId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(packets, ruvia::model_boxed_array<DebugPacketDto>));

} // namespace service::debug
