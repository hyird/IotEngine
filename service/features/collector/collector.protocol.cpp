#include <cstdint>
#include <span>
#include <type_traits>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/crypto.h>

#include "service/features/collector/collector.types.h"

namespace service::collector {

std::string executionVersion(const DeviceDefinition& device) {
    // 与命令校验共用设备投影。固定宽度整数和长度前缀避免平台、分隔符或结构体填充影响身份。
    ruvia::sha256 digest;
    const auto field = [&digest]<typename T>(const T& value) {
        if constexpr (std::is_integral_v<T> || std::is_enum_v<T>) {
            digest.update_u64_le(static_cast<std::uint64_t>(value));
        } else {
            const auto bytes = std::as_bytes(std::span(value));
            digest.update_u64_le(bytes.size());
            digest.update(bytes);
        }
    };
    const auto fields = [&field](const auto&... values) {
        (field(values), ...);
    };
    digest.update("collector:execution:v1");
    fields(device.id, device.modelId, device.code, device.linkId, device.linkMode, device.targetId, device.protocol);
    // MQTT 模板与匹配参数等并不全部展开为点位。
    fields(device.parameters, device.calculationConfig, device.timezone, device.sl651ResponseMode, device.registrationMode, device.registrationBytes, device.heartbeatMode, device.heartbeatBytes, device.modbusMode, device.slaveId, device.s7ConnectionMode, device.s7ConnectionType, device.s7Rack, device.s7Slot, device.s7LocalTsap, device.s7RemoteTsap, device.s7ProbeMode);
    const auto& mc = device.mcConnection;
    const auto& fins = device.finsConnection;
    const auto& meter = device.dlt645Connection;
    fields(mc.frame, mc.network, mc.station, mc.moduleIo, mc.multidrop, mc.monitoringTimer, fins.destinationNetwork, fins.destinationNode, fins.destinationUnit, fins.sourceNetwork, fins.sourceNode, fins.sourceUnit, meter.version, meter.wakeupBytes, meter.writePassword, meter.operatorCode);
    field(device.elements.size());
    for (const auto& point : device.elements) {
        fields(point.configKey, point.id, point.dataType, point.byteOrder, point.registerType, point.mqttField, point.address, point.quantity, point.decimals, point.area, point.dbNumber, point.start, point.startBit, point.size, point.functionCode, point.direction, point.guideHex, point.encoding, point.length, point.digits, point.writable, point.responseElement, point.positionMode, point.byteOffset);
    }
    const auto version = digest.finish();
    return ruvia::encode_lower_hex(version);
}

} // namespace service::collector
