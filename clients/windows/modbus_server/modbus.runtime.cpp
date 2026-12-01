#include "modbus.runtime.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <condition_variable>
#include <objbase.h>
#include <set>
#include <stdexcept>
#include <windows.h>

#include "../common/platform_http.h"
#include "../common/text.h"

namespace modbus_server {
namespace {

using namespace std::chrono_literals;
using iotvpn::PlatformHttpError;
constexpr std::string_view kEvents = "/v1/modbus-server/events";
constexpr std::string_view kCommandEvents = "/v1/modbus-server/commands/events";
constexpr std::array kReadAreas{ RegisterArea::coil, RegisterArea::discreteInput, RegisterArea::holding, RegisterArea::input };

Tokens parseTokens(const Json& data) {
    Tokens result{ data.at("token").get<std::string>(), data.at("refresh_token").get<std::string>() };
    if (result.access.empty() || result.refresh.empty()) {
        throw std::runtime_error("平台未返回有效会话");
    }
    return result;
}

std::string commandKey() {
    GUID guid{};
    if (FAILED(CoCreateGuid(&guid))) {
        throw std::runtime_error("无法创建命令 ID");
    }
    wchar_t text[39]{};
    if (StringFromGUID2(guid, text, 39) != 39) {
        throw std::runtime_error("无法生成命令 ID");
    }
    return iotvpn::utf8(std::wstring_view(text + 1, 36));
}

bool terminal(std::string_view status) {
    return status == "SUCCEEDED" || status == "FAILED" || status == "REJECTED" ||
        status == "UNKNOWN" || status == "READBACK_MISMATCH";
}

bool retryDelay(std::stop_token stop, std::chrono::milliseconds delay) {
    std::mutex mutex;
    std::unique_lock lock(mutex);
    std::condition_variable_any wake;
    wake.wait_for(lock, stop, delay, [] {
        return false;
    });
    return !stop.stop_requested();
}

std::vector<TcpSettings> collectEndpoints(const Settings& settings) {
    std::vector<TcpSettings> endpoints;
    std::set<std::pair<std::string, unsigned short>> seen;
    for (const auto& slave : settings.slaves) {
        if (seen.emplace(slave.tcp.address, slave.tcp.port).second) {
            endpoints.push_back(slave.tcp);
        }
    }
    return endpoints;
}

} // namespace

Tokens login(const PlatformAddress& address, std::string_view user, std::string_view password, std::stop_token stop) {
    Json body{ { "username", user }, { "password", password } };
    auto& secret = body["password"].get_ref<std::string&>();

    struct Wipe {
        std::string& text;

        ~Wipe() { SecureZeroMemory(text.data(), text.size()); }
    } wipe{ secret };

    return parseTokens(iotvpn::requestJson(address.host, address.port, address.tls, "POST", "/v1/auth/login", {}, &body, stop));
}

Tokens renewSession(const PlatformAddress& address, std::string_view refresh, std::stop_token stop) {
    const Json body{ { "refresh_token", refresh } };
    return parseTokens(iotvpn::requestJson(address.host, address.port, address.tls, "POST", "/v1/auth/refresh", {}, &body, stop));
}

Json platformDevices(const PlatformAddress& address, std::string_view access, std::stop_token stop) {
    auto data = iotvpn::requestJson(address.host, address.port, address.tls, "GET", "/v1/modbus-server/devices", access, nullptr, stop);
    if (!data.is_array()) {
        throw std::runtime_error("平台未返回设备列表");
    }
    return data;
}

Json platformPoints(const PlatformAddress& address, std::string_view access, std::string_view device, std::stop_token stop) {
    if (!uuid(device)) {
        throw std::invalid_argument("设备 ID 无效");
    }
    const auto path = "/v1/modbus-server/devices/" + std::string(device) + "/points";
    auto data = iotvpn::requestJson(address.host, address.port, address.tls, "GET", path, access, nullptr, stop);
    if (!data.is_array()) {
        throw std::runtime_error("平台未返回点位列表");
    }
    return data;
}

ModbusRuntime::ModbusRuntime(Settings settings, Tokens tokens, SaveRefresh saveRefresh)
    : settings_(std::move(settings)), saveRefresh_(std::move(saveRefresh)), tokens_(std::move(tokens)),
      transport_(collectEndpoints(settings_)) {
    for (const auto& slave : settings_.slaves) {
        auto& table = slaves_[SlaveKey{ slave.tcp.address, slave.tcp.port, slave.unit }];
        for (const auto& point : slave.mappings) {
            mappedElements_[point.deviceId].insert(point.elementId);
            auto& area = table[static_cast<std::size_t>(point.area)];
            for (unsigned n = 0; n < valueWidth(point.type); ++n) {
                area.emplace(point.address + n, &point);
            }
        }
    }
    if (tokens_.refresh.empty()) {
        throw std::runtime_error("请先登录平台");
    }
    subscription_ = std::jthread([this](std::stop_token stop) {
        subscribe(stop);
    });
    transport_.start([this](const std::string& address, unsigned short port, unsigned char unit, auto pdu, auto stop) {
        return reply(address, port, unit, pdu, stop);
    },
                     [this](std::string error) {
                         std::lock_guard lock(mutex_);
                         transportError_ = std::move(error);
                     });
}

ModbusRuntime::~ModbusRuntime() {
    subscription_.request_stop();
    transport_.stop();
    if (subscription_.joinable()) {
        subscription_.join();
    }
}

Json ModbusRuntime::status() const {
    std::lock_guard lock(mutex_);
    return { { "running", true }, { "ready", ready_ }, { "platform", platformStatus_ }, { "transportError", transportError_ }, { "writeError", writeError_ } };
}

Json ModbusRuntime::request(std::string_view method, std::string_view path, std::string_view token, const Json& body, std::stop_token stop) const {
    const auto& address = settings_.platform;
    return iotvpn::requestJson(address.host, address.port, address.tls, method, path, token, &body, stop);
}

void ModbusRuntime::disconnect(std::string message) {
    std::lock_guard lock(mutex_);
    ready_ = false;
    devices_.clear();
    platformStatus_ = std::move(message);
}

void ModbusRuntime::subscribe(std::stop_token stop) {
    auto delay = 1s;
    const auto& address = settings_.platform;
    std::string path(kEvents);
    path += "?deviceIds=";
    bool first = true;
    for (const auto& [deviceId, points] : mappedElements_) {
        if (!first) {
            path += "%2C";
        }
        path += deviceId;
        first = false;
    }
    while (!stop.stop_requested()) {
        try {
            Tokens tokens;
            {
                std::lock_guard lock(mutex_);
                tokens = tokens_;
            }
            if (tokens.access.empty()) {
                auto renewed = renewSession(address, tokens.refresh, stop);
                saveRefresh_(renewed.refresh);
                {
                    std::lock_guard lock(mutex_);
                    tokens_ = renewed;
                }
                tokens = std::move(renewed);
            }
            iotvpn::stream(address.host, address.port, address.tls, path, tokens.access, [this, &delay](std::string_view event, std::string_view body) {
                if (event == "error") {
                    iotvpn::platformEnvelope(body, 200, true);
                }
                if (event == "realtime") {
                    updateRealtime(body);
                    delay = 1s;
                }
                return true;
            },
                           stop);
            if (!stop.stop_requested()) {
                disconnect("平台事件流已断开，正在重连");
            }
        } catch (const PlatformHttpError& error) {
            if (stop.stop_requested()) {
                return;
            }
            if (error.isTokenExpired()) {
                std::lock_guard lock(mutex_);
                if (tokens_.access.empty()) {
                    ready_ = false;
                    devices_.clear();
                    platformStatus_ = "平台会话已过期，请重新登录";
                    return;
                }
                tokens_.access.clear();
                ready_ = false;
                devices_.clear();
                platformStatus_ = "正在续期平台会话";
            } else {
                disconnect("平台拒绝实时数据或暂时不可用（" + std::to_string(error.code) + "）");
            }
        } catch (const std::exception&) {
            if (!stop.stop_requested()) {
                disconnect("平台连接或数据异常，正在重连");
            }
        }
        if (!retryDelay(stop, delay)) {
            return;
        }
        delay = std::min(delay * 2, 30s);
    }
}

void ModbusRuntime::updateRealtime(std::string_view raw) {
    const auto frame = iotvpn::parseJson(raw);
    const bool delta = frame.contains("delta");
    iotvpn::requirePlatformSuccess(frame, 200);
    const auto& rows = delta ? frame.at("delta").at("upsert") : frame.at("data").at("list");
    if (!rows.is_array()) {
        throw std::runtime_error("实时数据格式无效");
    }
    std::map<std::string, Device, std::less<>> changed;
    for (const auto& row : rows) {
        const auto device = row.at("id").get<std::string>();
        const auto mapped = mappedElements_.find(device);
        if (mapped == mappedElements_.end()) {
            continue;
        }
        Device next;
        next.online = row.value("connected", false);
        next.canWrite = row.value("can_command", false);
        if (next.online && row.contains("elements")) {
            for (const auto& element : row.at("elements")) {
                const auto& id = element.at("id").get_ref<const std::string&>();
                if (mapped->second.contains(id) && element.value("quality", "") == "good" &&
                    element.value("visible", false) && element.contains("value") && element.at("value").is_string()) {
                    next.values.insert_or_assign(id, element.at("value").get<std::string>());
                }
            }
        }
        changed.insert_or_assign(device, std::move(next));
    }
    std::lock_guard lock(mutex_);
    if (!delta) {
        devices_ = std::move(changed);
        ready_ = true;
        platformStatus_ = "平台数据已同步";
    } else if (ready_) {
        const auto& removed = frame.at("delta").at("remove");
        if (!removed.is_array()) {
            throw std::runtime_error("实时数据增量格式无效");
        }
        for (const auto& id : removed) {
            devices_.erase(id.get<std::string>());
        }
        for (auto& [id, row] : changed) {
            devices_.insert_or_assign(id, std::move(row));
        }
    }
}

ModbusRuntime::Result ModbusRuntime::read(const RegisterTable& table, const ModbusRequest& request, RegisterArea area) {
    const auto& registers = table[static_cast<std::size_t>(area)];
    const bool bits = request.function <= 2;
    std::vector<unsigned char> bytes;
    bytes.reserve(request.quantity * (bits ? 1U : 2U));
    std::lock_guard lock(mutex_);
    if (!ready_) {
        return ModbusError::gatewayUnavailable;
    }
    const PointMapping* previous = nullptr;
    std::vector<unsigned char> encoded;
    for (unsigned address = request.address; address < request.address + static_cast<unsigned>(request.quantity); ++address) {
        const auto position = registers.find(address);
        if (position == registers.end()) {
            return ModbusError::illegalAddress;
        }
        const auto& point = *position->second;
        if (previous != &point) {
            const auto device = devices_.find(point.deviceId);
            if (device == devices_.end() || !device->second.online) {
                return ModbusError::gatewayTimeout;
            }
            const auto value = device->second.values.find(point.elementId);
            if (value == device->second.values.end()) {
                return ModbusError::gatewayTimeout;
            }
            try {
                encoded = encodeValue(point.type, value->second);
            } catch (const std::invalid_argument&) {
                return ModbusError::deviceFailure;
            }
            previous = &point;
        }
        if (bits) {
            bytes.push_back(encoded[0]);
        } else {
            const auto offset = (address - point.address) * 2;
            bytes.insert(bytes.end(), encoded.begin() + offset, encoded.begin() + offset + 2);
        }
    }
    return readResponse(request, bytes);
}

ModbusRuntime::Result ModbusRuntime::write(const RegisterTable& table, const ModbusRequest& request, RegisterArea area, std::stop_token stop) {
    const auto& registers = table[static_cast<std::size_t>(area)];
    const unsigned end = request.address + static_cast<unsigned>(request.quantity);
    const bool bits = area == RegisterArea::coil;
    std::string device, operation;
    std::set<std::string> seen;
    Json elements = Json::array();
    for (unsigned address = request.address; address < end;) {
        const auto position = registers.find(address);
        if (position == registers.end()) {
            return ModbusError::illegalAddress;
        }
        const auto& point = *position->second;
        const auto width = valueWidth(point.type);
        if (!point.writable || address != point.address || address + width > end) {
            return ModbusError::illegalAddress;
        }
        if (device.empty()) {
            device = point.deviceId;
            operation = point.mqttMessageId;
        }
        if (point.deviceId != device || point.mqttMessageId != operation || !seen.insert(point.elementId).second ||
            elements.size() == 256) {
            return ModbusError::illegalAddress;
        }
        const unsigned factor = bits ? 1 : 2;
        const auto offset = (address - request.address) * factor;
        try {
            elements.push_back({ { "elementId", point.elementId }, { "value", decodeValue(point.type, std::span(request.values).subspan(offset, width * factor)) } });
        } catch (const std::invalid_argument&) {
            return ModbusError::illegalValue;
        }
        address += width;
    }

    std::unique_lock gate(writeGate_, std::try_to_lock);
    if (!gate.owns_lock()) {
        return ModbusError::deviceBusy;
    }
    std::string token;
    {
        std::lock_guard lock(mutex_);
        if (!ready_ || tokens_.access.empty()) {
            return ModbusError::gatewayUnavailable;
        }
        const auto found = devices_.find(device);
        if (found == devices_.end() || !found->second.online) {
            return ModbusError::gatewayTimeout;
        }
        if (!found->second.canWrite) {
            return ModbusError::illegalAddress;
        }
        token = tokens_.access;
    }

    std::stop_source deadline;
    std::stop_callback cancelled(stop, [&] {
        deadline.request_stop();
    });
    std::jthread timer([&](std::stop_token timerStop) {
        if (retryDelay(timerStop, std::chrono::seconds(settings_.writeTimeout))) {
            deadline.request_stop();
        }
    });
    try {
        Json body{ { "elements", std::move(elements) }, { "idempotency_key", commandKey() } };
        if (!operation.empty()) {
            body["mqttMessageId"] = operation;
        }
        const auto accepted = this->request("POST", "/v1/modbus-server/devices/" + device + "/commands", token, body, deadline.get_token());
        const bool succeeded = waitForExecution(accepted.at("command_ids"), device, token, deadline.get_token());
        if (succeeded && !deadline.stop_requested()) {
            std::lock_guard lock(mutex_);
            const auto current = devices_.find(device);
            if (!ready_ || current == devices_.end() || !current->second.canWrite) {
                writeError_ = "平台连接或设备操作权限已变化，无法确认写入";
                return ModbusError::deviceFailure;
            }
            writeError_.clear();
            return writeResponse(request);
        }
    } catch (const std::exception&) {
        // An interrupted POST may have reached the server. Never resubmit it.
        std::lock_guard lock(mutex_);
        writeError_ = "写入失败或设备执行结果未确认";
        return deadline.stop_requested() ? ModbusError::gatewayTimeout : ModbusError::deviceFailure;
    }
    std::lock_guard lock(mutex_);
    if (writeError_.empty() || deadline.stop_requested()) {
        writeError_ = "未收到设备执行成功回执";
    }
    return deadline.stop_requested() ? ModbusError::gatewayTimeout : ModbusError::deviceFailure;
}

bool ModbusRuntime::waitForExecution(const Json& commandIds, std::string_view device, std::string token, std::stop_token stop) {
    if (!commandIds.is_array() || commandIds.empty() || commandIds.size() > 256) {
        throw std::runtime_error("命令回执 ID 无效");
    }
    std::set<std::string> expected;
    std::string path = std::string(kCommandEvents) + "?commandIds=";
    for (const auto& id : commandIds) {
        const auto command = id.get<std::string>();
        if (!uuid(command) || !expected.insert(command).second) {
            throw std::runtime_error("命令回执 ID 无效");
        }
        if (expected.size() > 1) {
            path += "%2C";
        }
        path += command;
    }
    const auto& endpoint = settings_.platform;
    bool complete = false;
    bool success = false;
    auto delay = 250ms;
    while (!stop.stop_requested()) {
        try {
            iotvpn::stream(endpoint.host, endpoint.port, endpoint.tls, path, token, [&](std::string_view event, std::string_view body) {
                if (event == "error") {
                    iotvpn::platformEnvelope(body, 200, true);
                }
                if (event != "commands") {
                    return true;
                }
                const auto data = iotvpn::platformEnvelope(body, 200);
                auto remaining = expected;
                bool allSucceeded = true;
                for (const auto& row : data.at("statuses")) {
                    const auto id = row.at("command_id").get<std::string>();
                    if (!remaining.erase(id) || row.at("device_id").get_ref<const std::string&>() != device) {
                        throw std::runtime_error("命令回执身份不匹配");
                    }
                    const auto state = row.at("status").get<std::string>();
                    if (state != "SUCCEEDED") {
                        allSucceeded = false;
                    }
                    if (terminal(state) && state != "SUCCEEDED") {
                        std::lock_guard lock(mutex_);
                        writeError_ = "设备命令状态：" + state;
                        complete = true;
                        return false;
                    }
                }
                if (remaining.empty() && allSucceeded && data.value("complete", false)) {
                    complete = success = true;
                    return false;
                }
                return true;
            },
                           stop);
        } catch (const PlatformHttpError& error) {
            if (error.httpStatus == 403 || error.httpStatus == 404 || (!error.isTokenExpired() && error.httpStatus < 500)) {
                throw;
            }
        } catch (const std::exception&) {
            if (stop.stop_requested()) {
                return false;
            }
        }
        if (complete) {
            return success;
        }
        if (!retryDelay(stop, delay)) {
            return false;
        }
        delay = std::min(delay * 2, 2000ms);
        std::lock_guard lock(mutex_);
        if (!tokens_.access.empty()) {
            token = tokens_.access;
        }
    }
    return false;
}

std::vector<unsigned char> ModbusRuntime::reply(
    const std::string& address,
    unsigned short port,
    unsigned char unit,
    std::span<const unsigned char> pdu,
    std::stop_token stop
) {
    if (pdu.empty()) {
        return errorResponse(0, ModbusError::illegalValue);
    }
    const auto slave = slaves_.find(SlaveKey{ address, port, unit });
    if (slave == slaves_.end()) {
        return errorResponse(pdu[0], ModbusError::gatewayUnavailable);
    }
    const auto decoded = decodeRequest(pdu);
    if (const auto* error = std::get_if<ModbusError>(&decoded)) {
        return errorResponse(pdu[0], *error);
    }
    const auto& request = std::get<ModbusRequest>(decoded);
    auto result = request.function <= 4
        ? read(slave->second, request, kReadAreas[request.function - 1])
        : write(slave->second, request, request.function == 5 || request.function == 15 ? RegisterArea::coil : RegisterArea::holding, stop);
    if (const auto* error = std::get_if<ModbusError>(&result)) {
        return errorResponse(pdu[0], *error);
    }
    return std::get<std::vector<unsigned char>>(std::move(result));
}

} // namespace modbus_server
