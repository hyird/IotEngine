#include "modbus.runtime.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <condition_variable>
#include <objbase.h>
#include <optional>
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

bool isSessionInvalid(const PlatformHttpError& error) {
    return error.httpStatus == 401 || error.httpStatus == 403 || error.isTokenExpired() ||
        error.code == 11002 || error.code == 11007 || error.code == 11008;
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

ModbusRuntime::ModbusRuntime(
    Settings settings,
    Tokens tokens,
    SaveRefresh saveRefresh,
    ClearRefresh clearRefresh,
    std::chrono::milliseconds sessionRenewalInterval
)
    : settings_(std::move(settings)), saveRefresh_(std::move(saveRefresh)), clearRefresh_(std::move(clearRefresh)),
      sessionRenewalInterval_(sessionRenewalInterval), tokens_(std::move(tokens)), transport_(collectEndpoints(settings_)) {
    for (const auto& slave : settings_.slaves) {
        auto binding = bindings_.try_emplace(slave.deviceId).first;
        auto& table = slaves_.try_emplace(SlaveKey{ slave.tcp.address, slave.tcp.port, slave.unit }, binding->first, binding->second).first->second.registers;
        for (const auto& point : slave.mappings) {
            if (point.readable) {
                binding->second.elements.emplace(point.elementId);
            }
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
    if (sessionRenewalInterval_ > std::chrono::milliseconds::zero()) {
        sessionRenewal_ = std::jthread([this](std::stop_token stop) {
            keepSessionAlive(stop);
        });
    }
    transport_.start([this](const std::string& address, unsigned short port, unsigned char unit, auto pdu, auto stop) {
        return reply(address, port, unit, pdu, stop);
    },
                     [this](std::string error, bool fatal) {
                         std::lock_guard lock(mutex_);
                         if (fatal) {
                             fatalTransportError_ = std::move(error);
                         } else {
                             transportError_ = std::move(error);
                         }
                     });
}

ModbusRuntime::~ModbusRuntime() {
    runtimeStop_.request_stop();
    sessionRenewal_.request_stop();
    subscription_.request_stop();
    transport_.stop();
    if (sessionRenewal_.joinable()) {
        sessionRenewal_.join();
    }
    if (subscription_.joinable()) {
        subscription_.join();
    }
}

Json ModbusRuntime::status() const {
    std::lock_guard lock(mutex_);
    const auto& transportMessage = !fatalTransportError_.empty() ? fatalTransportError_ : transportError_;
    return { { "running", true }, { "ready", ready_ }, { "sessionExpired", sessionExpired_ }, { "platform", platformStatus_ }, { "transportError", transportMessage }, { "writeError", writeError_ } };
}

Tokens ModbusRuntime::currentTokens() const {
    std::lock_guard lock(mutex_);
    return tokens_;
}

void logoutSession(const PlatformAddress& address, const Tokens& tokens, std::stop_token stop) noexcept {
    const Json emptyBody = Json::object();
    const auto sendLogout = [&](std::string_view accessToken) {
        (void)iotvpn::requestJson(address.host, address.port, address.tls, "POST", "/v1/auth/logout", accessToken, &emptyBody, stop);
    };
    if (!tokens.access.empty()) {
        try {
            sendLogout(tokens.access);
            return;
        } catch (const PlatformHttpError& error) {
            if (!error.isTokenExpired() || tokens.refresh.empty()) {
                return;
            }
        } catch (...) {
            return;
        }
    }
    if (tokens.refresh.empty()) {
        return;
    }
    try {
        const auto renewed = renewSession(address, tokens.refresh, stop);
        sendLogout(renewed.access);
    } catch (...) {
    }
}

Json ModbusRuntime::request(std::string_view method, std::string_view path, std::string_view token, const Json& body, std::stop_token stop) const {
    const auto& address = settings_.platform;
    return iotvpn::requestJson(address.host, address.port, address.tls, method, path, token, &body, stop);
}

void ModbusRuntime::disconnect(std::string message) {
    std::lock_guard lock(mutex_);
    if (sessionExpired_) {
        return;
    }
    ready_ = false;
    devices_.clear();
    platformStatus_ = std::move(message);
}

void ModbusRuntime::markSessionExpired() {
    {
        std::lock_guard lock(mutex_);
        sessionExpired_ = true;
        ready_ = false;
        devices_.clear();
        tokens_.access.clear();
        tokens_.refresh.clear();
        platformStatus_ = "平台会话已过期，请重新登录";
    }
    if (clearRefresh_) {
        try {
            clearRefresh_();
        } catch (...) {
        }
    }
    sessionRenewal_.request_stop();
    subscription_.request_stop();
}

void ModbusRuntime::keepSessionAlive(std::stop_token stop) {
    while (retryDelay(stop, sessionRenewalInterval_)) {
        std::string currentAccess;
        {
            std::lock_guard lock(mutex_);
            if (sessionExpired_) {
                return;
            }
            currentAccess = tokens_.access;
        }
        try {
            (void)refreshAccessToken(currentAccess);
        } catch (const PlatformHttpError& error) {
            if (isSessionInvalid(error)) {
                return;
            }
        } catch (const std::exception&) {
            // Transient network/platform error: keep the active SSE connection undisturbed
            // and let the next renewal cycle or SSE reconnect rotate the session token.
        }
    }
}

std::string ModbusRuntime::refreshAccessToken(std::string_view failedAccess) {
    std::lock_guard refreshLock(refreshMutex_);
    std::string refreshToken;
    {
        std::lock_guard lock(mutex_);
        if (sessionExpired_) {
            throw PlatformHttpError("平台会话已过期，请重新登录", 401, 11006);
        }
        if (!tokens_.access.empty() && tokens_.access != failedAccess) {
            return tokens_.access;
        }
        refreshToken = tokens_.refresh;
    }
    if (refreshToken.empty()) {
        markSessionExpired();
        throw PlatformHttpError("平台会话已过期，请重新登录", 401, 11006);
    }
    try {
        // Use the runtime-lifetime stop token so a short per-write timeout cannot abort
        // an in-flight global refresh-token rotation and invalidate the whole gateway session.
        auto renewed = renewSession(settings_.platform, refreshToken, runtimeStop_.get_token());
        std::string refreshedAccess;
        std::string refreshedToken = renewed.refresh;
        {
            std::lock_guard lock(mutex_);
            tokens_ = std::move(renewed);
            sessionExpired_ = false;
            refreshedAccess = tokens_.access;
        }
        try {
            saveRefresh_(refreshedToken);
        } catch (...) {
            // Keep the rotated token in memory even if persisting to registry transiently fails.
        }
        return refreshedAccess;
    } catch (const PlatformHttpError& error) {
        if (isSessionInvalid(error)) {
            markSessionExpired();
        }
        throw;
    }
}

void ModbusRuntime::subscribe(std::stop_token stop) {
    auto delay = 1s;
    unsigned consecutiveRefreshRetries = 0;
    const auto& address = settings_.platform;
    std::string path(kEvents);
    path += "?deviceIds=";
    bool first = true;
    for (const auto& [deviceId, binding] : bindings_) {
        if (!first) {
            path += "%2C";
        }
        path += deviceId;
        first = false;
    }
    while (!stop.stop_requested()) {
        std::string accessToken;
        try {
            {
                std::lock_guard lock(mutex_);
                if (sessionExpired_) {
                    return;
                }
                accessToken = tokens_.access;
            }
            if (accessToken.empty()) {
                accessToken = refreshAccessToken({});
            }
            iotvpn::stream(address.host, address.port, address.tls, path, accessToken, [this, &delay, &consecutiveRefreshRetries](std::string_view event, std::string_view body) {
                if (event == "error") {
                    iotvpn::platformEnvelope(body, 200, true);
                }
                if (event == "realtime") {
                    updateRealtime(body);
                    delay = 1s;
                    consecutiveRefreshRetries = 0;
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
                try {
                    (void)refreshAccessToken(accessToken);
                    if (++consecutiveRefreshRetries == 1) {
                        delay = 1s;
                        continue;
                    }
                    disconnect("平台持续拒绝已续期会话，正在退避重连");
                } catch (const PlatformHttpError& refreshError) {
                    if (stop.stop_requested()) {
                        return;
                    }
                    if (isSessionInvalid(refreshError)) {
                        return;
                    }
                    disconnect("续期平台会话失败，正在重试（" + std::to_string(refreshError.code) + "）");
                } catch (const std::exception&) {
                    if (stop.stop_requested()) {
                        return;
                    }
                    disconnect("续期平台会话异常，正在重试");
                }
            } else {
                consecutiveRefreshRetries = 0;
                disconnect("平台拒绝实时数据或暂时不可用（" + std::to_string(error.code) + "）");
            }
        } catch (const std::exception&) {
            consecutiveRefreshRetries = 0;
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
    const auto frame = iotvpn::parseJson(raw, iotvpn::MaxHttpMessageBytes);
    const bool delta = frame.contains("delta");
    iotvpn::requirePlatformSuccess(frame, 200);
    const auto& rows = delta ? frame.at("delta").at("upsert") : frame.at("data").at("list");
    if (!rows.is_array()) {
        throw std::runtime_error("实时数据格式无效");
    }
    std::map<std::string, Device, std::less<>> changed;
    for (const auto& row : rows) {
        const auto device = row.at("id").get<std::string>();
        const auto mapped = bindings_.find(device);
        if (mapped == bindings_.end()) {
            continue;
        }
        Device next;
        const auto state = row.find("runtimeState");
        next.online = state != row.end() && *state == "online";
        next.canWrite = row.value("can_command", false);
        if (next.online && row.contains("elements")) {
            for (const auto& element : row.at("elements")) {
                const auto& id = element.at("id").get_ref<const std::string&>();
                if (mapped->second.elements.contains(id) && element.value("quality", "") == "good" &&
                    element.value("visible", false) && element.contains("value") && element.at("value").is_string()) {
                    next.values.insert_or_assign(id, element.at("value").get<std::string>());
                }
            }
        }
        changed.insert_or_assign(device, std::move(next));
    }
    std::lock_guard lock(mutex_);
    if (sessionExpired_) {
        return;
    }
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

ModbusRuntime::Result ModbusRuntime::read(const SlaveMapping& slave, const ModbusRequest& request, RegisterArea area) {
    const auto& registers = slave.registers[static_cast<std::size_t>(area)];
    auto position = registers.find(request.address);
    if (position == registers.end()) {
        return ModbusError::illegalAddress;
    }
    std::lock_guard lock(mutex_);
    const auto device = ready_ ? devices_.find(slave.deviceId) : devices_.end();
    std::optional<ModbusError> sampleError;
    if (!ready_) {
        sampleError = ModbusError::gatewayUnavailable;
    } else if (device == devices_.end() || !device->second.online) {
        sampleError = ModbusError::gatewayTimeout;
    }
    const bool bits = request.function <= 2;
    std::vector<unsigned char> bytes;
    if (!sampleError) {
        bytes.reserve(request.quantity * (bits ? 1U : 2U));
    }
    const PointMapping* previous = nullptr;
    std::vector<unsigned char> encoded;
    const unsigned end = request.address + static_cast<unsigned>(request.quantity);
    for (unsigned address = request.address; address < end; ++address, ++position) {
        if (position == registers.end() || position->first != address || !position->second->readable) {
            return ModbusError::illegalAddress;
        }
        // Validate the entire address range even if no sample can be returned.
        if (sampleError) {
            continue;
        }
        const auto& point = *position->second;
        if (previous != &point) {
            const auto value = device->second.values.find(point.elementId);
            if (value == device->second.values.end()) {
                sampleError = ModbusError::gatewayTimeout;
                continue;
            }
            try {
                encoded = encodeValue(point.type, value->second);
            } catch (const std::invalid_argument&) {
                sampleError = ModbusError::deviceFailure;
                continue;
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
    if (sampleError) {
        return *sampleError;
    }
    return readResponse(request, bytes);
}

ModbusRuntime::Result ModbusRuntime::write(const SlaveMapping& slave, const ModbusRequest& request, RegisterArea area, std::stop_token stop) {
    const auto& registers = slave.registers[static_cast<std::size_t>(area)];
    const unsigned end = request.address + static_cast<unsigned>(request.quantity);
    const bool bits = area == RegisterArea::coil;
    std::string_view operation;
    std::set<std::string_view> seen;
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
        if (address == request.address) {
            operation = point.mqttMessageId;
        }
        if (point.mqttMessageId != operation || !seen.insert(point.elementId).second ||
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

    std::unique_lock gate(slave.device.writeGate, std::defer_lock);
    std::string token;
    {
        std::lock_guard lock(mutex_);
        if (!ready_ || tokens_.access.empty()) {
            return ModbusError::gatewayUnavailable;
        }
        const auto found = devices_.find(slave.deviceId);
        if (found == devices_.end() || !found->second.online) {
            return ModbusError::gatewayTimeout;
        }
        if (!found->second.canWrite) {
            return ModbusError::illegalAddress;
        }
        if (!gate.try_lock()) {
            return ModbusError::deviceBusy;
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
    std::string executionFailure;
    try {
        Json body{ { "elements", std::move(elements) }, { "idempotency_key", commandKey() } };
        if (!operation.empty()) {
            body["mqttMessageId"] = operation;
        }
        std::string path = "/v1/modbus-server/devices/";
        path += slave.deviceId;
        path += "/commands";
        Json accepted;
        for (bool refreshed = false;; refreshed = true) {
            try {
                accepted = this->request("POST", path, token, body, deadline.get_token());
                break;
            } catch (const PlatformHttpError& error) {
                // Only command admission can establish target unavailability; other 409s include idempotency conflicts.
                if (error.httpStatus == 409 && error.code == 24003) {
                    std::lock_guard lock(mutex_);
                    writeError_ = "平台拒绝写入：设备离线或命令通道不可用（24003）";
                    return ModbusError::gatewayTimeout;
                }
                if (refreshed || !error.isTokenExpired()) {
                    throw;
                }
            }
            // Auth middleware rejected the expired token before command admission; safe to retry once with refreshed token.
            token = refreshAccessToken(token);
            if (deadline.stop_requested()) {
                return ModbusError::gatewayTimeout;
            }
        }
        const bool succeeded = waitForExecution(accepted.at("command_ids"), slave.deviceId, token, executionFailure, deadline.get_token());
        if (succeeded && !deadline.stop_requested()) {
            std::lock_guard lock(mutex_);
            const auto current = devices_.find(slave.deviceId);
            if (!ready_ || current == devices_.end() || !current->second.canWrite) {
                writeError_ = "平台连接或设备操作权限已变化，无法确认写入";
                return ModbusError::deviceFailure;
            }
            if (!current->second.online) {
                writeError_ = "设备已离线，无法确认写入";
                return ModbusError::gatewayTimeout;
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
    writeError_ = executionFailure.empty() || deadline.stop_requested()
        ? "未收到设备执行成功回执"
        : std::move(executionFailure);
    return deadline.stop_requested() ? ModbusError::gatewayTimeout : ModbusError::deviceFailure;
}

bool ModbusRuntime::waitForExecution(const Json& commandIds, std::string_view deviceId, std::string token, std::string& failure, std::stop_token stop) {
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
    unsigned consecutiveRefreshRetries = 0;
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
                consecutiveRefreshRetries = 0;
                auto remaining = expected;
                bool allSucceeded = true;
                for (const auto& row : data.at("statuses")) {
                    const auto id = row.at("command_id").get<std::string>();
                    if (!remaining.erase(id) || row.at("device_id").get_ref<const std::string&>() != deviceId) {
                        throw std::runtime_error("命令回执身份不匹配");
                    }
                    const auto state = row.at("status").get<std::string>();
                    if (state != "SUCCEEDED") {
                        allSucceeded = false;
                    }
                    if (terminal(state) && state != "SUCCEEDED") {
                        failure = "设备命令状态：" + state;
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
            if (error.isTokenExpired()) {
                try {
                    token = refreshAccessToken(token);
                    if (++consecutiveRefreshRetries == 1 && !stop.stop_requested()) {
                        continue;
                    }
                } catch (const PlatformHttpError& refreshError) {
                    if (isSessionInvalid(refreshError)) {
                        throw;
                    }
                } catch (const std::exception&) {
                    if (stop.stop_requested()) {
                        return false;
                    }
                }
            } else if (error.httpStatus == 403 || error.httpStatus == 404 || error.httpStatus < 500) {
                throw;
            }
        } catch (const std::exception&) {
            consecutiveRefreshRetries = 0;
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
    {
        std::lock_guard lock(mutex_);
        if (!transportError_.empty()) {
            transportError_.clear();
        }
    }
    return std::get<std::vector<unsigned char>>(std::move(result));
}

} // namespace modbus_server
