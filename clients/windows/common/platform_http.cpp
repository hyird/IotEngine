#include "platform_http.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cwctype>
#include <mutex>
#include <span>
#include <windows.h>
#include <winhttp.h>

#include "text.h"
#include "win32.h"

namespace iotvpn {
namespace {
struct InternetHandle {
    HINTERNET value = nullptr;

    ~InternetHandle() {
        if (value) {
            WinHttpCloseHandle(value);
        }
    }
};

struct AsyncState {
    std::mutex mutex;
    std::condition_variable_any ready;
    DWORD wanted = 0, bytes = 0, error = 0;
    bool done = false, closed = false;
};

void CALLBACK callback(HINTERNET, DWORD_PTR context, DWORD event, LPVOID information, DWORD length) {
    if (!context) {
        return;
    }
    auto& state = *reinterpret_cast<AsyncState*>(context);
    std::lock_guard lock(state.mutex);
    if (event == WINHTTP_CALLBACK_STATUS_HANDLE_CLOSING) {
        state.closed = true;
    } else if (event == WINHTTP_CALLBACK_STATUS_REQUEST_ERROR) {
        state.error = static_cast<WINHTTP_ASYNC_RESULT*>(information)->dwError;
    } else if (event == state.wanted) {
        state.done = true;
        state.bytes = event == WINHTTP_CALLBACK_STATUS_DATA_AVAILABLE ? *static_cast<DWORD*>(information) : length;
    }
    state.ready.notify_all();
}

HINTERNET sharedSession(bool stream) {
    static std::mutex sessionGate;
    static HINTERNET requestSession = nullptr;
    static HINTERNET streamSession = nullptr;
    std::lock_guard lock(sessionGate);
    HINTERNET& target = stream ? streamSession : requestSession;
    if (!target) {
        HINTERNET handle = WinHttpOpen(
            L"IotEngine Windows",
            WINHTTP_ACCESS_TYPE_AUTOMATIC_PROXY,
            WINHTTP_NO_PROXY_NAME,
            WINHTTP_NO_PROXY_BYPASS,
            WINHTTP_FLAG_ASYNC
        );
        if (!handle) {
            win32Error("Cannot initialize HTTPS transport");
        }
        if (!WinHttpSetTimeouts(handle, 10000, 15000, 15000, stream ? 65000 : 45000)) {
            WinHttpCloseHandle(handle);
            win32Error("Cannot configure HTTPS timeouts");
        }
        const auto configureProtocols = [&](DWORD flags) {
            return WinHttpSetOption(handle, WINHTTP_OPTION_SECURE_PROTOCOLS, &flags, sizeof(flags));
        };
        if (
#ifdef WINHTTP_FLAG_SECURE_PROTOCOL_TLS1_3
            !configureProtocols(WINHTTP_FLAG_SECURE_PROTOCOL_TLS1_2 | WINHTTP_FLAG_SECURE_PROTOCOL_TLS1_3) &&
#endif
            !configureProtocols(WINHTTP_FLAG_SECURE_PROTOCOL_TLS1_2)
        ) {
            WinHttpCloseHandle(handle);
            win32Error("Cannot configure HTTPS TLS protocols");
        }
        target = handle;
    }
    return target;
}

class AsyncRequest {
  public:
    ~AsyncRequest() { close(); }

    void open(const std::wstring& host, unsigned short port, bool tls, std::string_view method, std::string_view path, std::string_view token, bool stream) {
        stream_ = stream;
        HINTERNET session = sharedSession(stream);
        connection_.value = WinHttpConnect(session, host.c_str(), port, 0);
        if (!connection_.value) {
            win32Error("Cannot connect to platform");
        }
        const auto verb = utf16(method), resource = utf16(path);
        request_ = WinHttpOpenRequest(connection_.value, verb.c_str(), resource.c_str(), nullptr, WINHTTP_NO_REFERER, WINHTTP_DEFAULT_ACCEPT_TYPES, tls ? WINHTTP_FLAG_SECURE : 0);
        if (!request_) {
            win32Error("Cannot create HTTPS request");
        }
        DWORD disable = WINHTTP_DISABLE_REDIRECTS;
        if (!WinHttpSetOption(request_, WINHTTP_OPTION_DISABLE_FEATURE, &disable, sizeof(disable))) {
            win32Error("Cannot disable HTTPS redirects");
        }
        DWORD_PTR pointer = reinterpret_cast<DWORD_PTR>(&state_);
        if (!WinHttpSetOption(request_, WINHTTP_OPTION_CONTEXT_VALUE, &pointer, sizeof(pointer))) {
            win32Error("Cannot set HTTPS callback context");
        }
        if (WinHttpSetStatusCallback(request_, callback, WINHTTP_CALLBACK_FLAG_ALL_COMPLETIONS | WINHTTP_CALLBACK_FLAG_HANDLES, 0) == WINHTTP_INVALID_STATUS_CALLBACK) {
            win32Error("Cannot create asynchronous HTTPS callback");
        }
        registered_ = true;
        headers_ = stream ? L"Accept: text/event-stream\r\n" : L"Accept: application/json\r\n";
        if (!token.empty()) {
            if (token.size() > 16384 || token.find_first_of("\r\n \t") != std::string_view::npos) {
                throw std::runtime_error("Invalid authorization token");
            }
            headers_ += L"Authorization: Bearer " + utf16(token) + L"\r\n";
        }
    }

    void send(const Json* body, std::stop_token stop) {
        struct Payload {
            std::string text;

            ~Payload() {
                if (!text.empty()) {
                    SecureZeroMemory(text.data(), text.size());
                }
            }
        } payload{ body ? body->dump() : std::string{} };

        auto headers = headers_;
        if (body) {
            headers += L"Content-Type: application/json\r\n";
        }
        perform(WINHTTP_CALLBACK_STATUS_SENDREQUEST_COMPLETE, [&] {
            return WinHttpSendRequest(request_, headers.c_str(), static_cast<DWORD>(headers.size()), body ? payload.text.data() : WINHTTP_NO_REQUEST_DATA, static_cast<DWORD>(payload.text.size()), static_cast<DWORD>(payload.text.size()), reinterpret_cast<DWORD_PTR>(&state_));
        },
                stop);
        perform(WINHTTP_CALLBACK_STATUS_HEADERS_AVAILABLE, [&] {
            return WinHttpReceiveResponse(request_, nullptr);
        },
                stop);
        DWORD bytes = sizeof(status_);
        if (!WinHttpQueryHeaders(request_, WINHTTP_QUERY_STATUS_CODE | WINHTTP_QUERY_FLAG_NUMBER, WINHTTP_HEADER_NAME_BY_INDEX, &status_, &bytes, WINHTTP_NO_HEADER_INDEX)) {
            win32Error("Cannot read platform status");
        }
    }

    DWORD status() const { return status_; }

    std::wstring contentType() const {
        DWORD bytes = 0;
        WinHttpQueryHeaders(request_, WINHTTP_QUERY_CONTENT_TYPE, WINHTTP_HEADER_NAME_BY_INDEX, nullptr, &bytes, WINHTTP_NO_HEADER_INDEX);
        if (!bytes || bytes > 4096) {
            return {};
        }
        std::wstring result(bytes / sizeof(wchar_t), L'\0');
        if (!WinHttpQueryHeaders(request_, WINHTTP_QUERY_CONTENT_TYPE, WINHTTP_HEADER_NAME_BY_INDEX, result.data(), &bytes, WINHTTP_NO_HEADER_INDEX)) {
            return {};
        }
        result.resize(bytes / sizeof(wchar_t));
        while (!result.empty() && result.back() == 0) {
            result.pop_back();
        }
        return result;
    }

    DWORD read(std::span<char> buffer, std::stop_token stop) {
        // SSE responses stay open. Read only available bytes rather than waiting
        // for WinHTTP to fill an 8 KiB buffer with future snapshots/heartbeats.
        const auto available = perform(WINHTTP_CALLBACK_STATUS_DATA_AVAILABLE, [&] {
            return WinHttpQueryDataAvailable(request_, nullptr);
        },
                                       stop);
        if (!available) {
            return 0;
        }
        const auto size = std::min(available, static_cast<DWORD>(buffer.size()));
        return perform(WINHTTP_CALLBACK_STATUS_READ_COMPLETE, [&] {
            return WinHttpReadData(request_, buffer.data(), size, nullptr);
        },
                       stop);
    }

  private:
    template <class Operation>
    DWORD perform(DWORD event, Operation operation, std::stop_token stop) {
        if (stop.stop_requested()) {
            throw std::runtime_error("操作已取消。");
        }
        {
            std::lock_guard lock(state_.mutex);
            state_.wanted = event;
            state_.done = false;
            state_.error = 0;
            state_.bytes = 0;
        }
        if (!operation() && GetLastError() != ERROR_IO_PENDING) {
            win32Error("HTTPS operation failed");
        }
        std::unique_lock lock(state_.mutex);
        const auto timeout = (stream_ && (event == WINHTTP_CALLBACK_STATUS_DATA_AVAILABLE || event == WINHTTP_CALLBACK_STATUS_READ_COMPLETE))
            ? std::chrono::seconds(65)
            : std::chrono::seconds(45);
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        const bool ready = state_.ready.wait_until(lock, stop, deadline, [&] {
            return state_.done || state_.error;
        });
        if (!ready || state_.error) {
            const auto error = state_.error;
            lock.unlock();
            // Drain pending I/O while the caller's send/read buffers are still alive.
            close();
            if (error == ERROR_WINHTTP_TIMEOUT) {
                throw std::runtime_error("平台响应超时，服务会自动重试。");
            }
            if (error == ERROR_WINHTTP_CONNECTION_ERROR || error == ERROR_WINHTTP_INCORRECT_HANDLE_STATE) {
                throw std::runtime_error("平台连接已重置，服务正在自动重连。");
            }
            if (error == ERROR_WINHTTP_OPERATION_CANCELLED) {
                throw std::runtime_error("操作已取消。");
            }
            if (error) {
                win32Error("Platform request failed", error);
            }
            throw std::runtime_error(stop.stop_requested() ? "操作已取消。" : "平台响应超时，服务会自动重试。");
        }
        return state_.bytes;
    }

    void close() noexcept {
        if (!request_) {
            return;
        }
        // All operations run on this thread. Async WinHTTP calls have returned before cancellation here.
        // The callback context lives until HANDLE_CLOSING, including callbacks arriving after CloseHandle.
        WinHttpCloseHandle(request_);
        request_ = nullptr;
        if (registered_) {
            std::unique_lock lock(state_.mutex);
            state_.ready.wait(lock, [&] {
                return state_.closed;
            });
        }
    }

    AsyncState state_;
    InternetHandle connection_;
    HINTERNET request_ = nullptr;
    bool registered_ = false;
    bool stream_ = false;
    DWORD status_ = 0;
    std::wstring headers_;
};

int statusForCode(int code) {
    switch (code) {
        case 11004:
        case 11005:
        case 11006:
            return 401;
        case 11002:
        case 11007:
        case 18005:
        case 21011:
            return 403;
        case 10003:
        case 11008:
        case 18001:
        case 18012:
        case 21004:
        case 24002:
            return 404;
        case 10005:
            return 406;
        case 18011:
        case 18013:
        case 21002:
        case 21003:
        case 21010:
        case 24003:
        case 24004:
        case 24005:
            return 409;
        case 21009:
            return 410;
        case 10006:
            return 413;
        case 10007:
            return 415;
        case 10001:
        case 10002:
        case 18002:
        case 18010:
        case 21001:
        case 24001:
            return 400;
        case 10008:
            return 502;
        case 10009:
        case 21005:
            return 503;
        case 10010:
            return 504;
        default:
            return 500;
    }
}

std::string readBody(AsyncRequest& request, std::stop_token stop) {
    std::string body;
    std::array<char, 8192> buffer{};
    for (;;) {
        const auto count = request.read(buffer, stop);
        if (!count) {
            return body;
        }
        if (body.size() + count > MaxHttpMessageBytes) {
            throw std::runtime_error("平台响应超过 8 MiB。");
        }
        body.append(buffer.data(), count);
    }
}
} // namespace

void requirePlatformSuccess(const Json& document, int status, bool errorEvent) {
    const bool valid = document.is_object() && document.contains("code") && document["code"].is_number_integer();
    const int code = valid ? document["code"].get<int>() : 10004;
    if (status < 200 || status >= 300 || code != 0 || errorEvent) {
        std::string message = "平台请求失败（" + std::to_string(status) + "）。";
        if (document.is_object() && document.contains("message") && document["message"].is_string()) {
            message = document["message"].get<std::string>();
        }
        throw PlatformHttpError(message, status >= 200 && status < 300 ? statusForCode(code) : status, code);
    }
}

Json platformEnvelope(std::string_view body, int status, bool errorEvent) {
    Json document;
    try {
        document = parseJson(body, MaxHttpMessageBytes);
    } catch (const Json::exception&) {
        // Preserve the HTTP status even when upstream returned a non-JSON body.
    }
    requirePlatformSuccess(document, status, errorEvent);
    return document.value("data", Json());
}

Json requestJson(const std::wstring& host, unsigned short port, bool tls, std::string_view method, std::string_view path, std::string_view token, const Json* body, std::stop_token stop) {
    AsyncRequest request;
    request.open(host, port, tls, method, path, token, false);
    request.send(body, stop);
    return platformEnvelope(readBody(request, stop), static_cast<int>(request.status()));
}

void stream(const std::wstring& host, unsigned short port, bool tls, std::string_view path, std::string_view token, const SseReceiver& receive, std::stop_token stop) {
    AsyncRequest request;
    request.open(host, port, tls, "GET", path, token, true);
    request.send(nullptr, stop);
    if (request.status() < 200 || request.status() >= 300) {
        platformEnvelope(readBody(request, stop), static_cast<int>(request.status()));
        return;
    }
    auto contentType = request.contentType();
    std::transform(contentType.begin(), contentType.end(), contentType.begin(), [](wchar_t c) {
        return static_cast<wchar_t>(towlower(c));
    });
    if (contentType != L"text/event-stream" && !contentType.starts_with(L"text/event-stream;")) {
        throw std::runtime_error("平台没有返回 SSE 配置流。");
    }
    SseParser parser;
    std::array<char, 8192> buffer{};
    for (;;) {
        const auto count = request.read(buffer, stop);
        if (!count) {
            return;
        }
        if (!parser.feed({ buffer.data(), count }, [&](std::string_view event, std::string_view data) {
                return receive(event, data);
            })) {
            return;
        }
    }
}

bool SseParser::feed(std::string_view bytes, const std::function<bool(std::string_view, std::string_view)>& callback) {
    for (const char character : bytes) {
        if (character != '\n') {
            if (line_.size() == MaxHttpMessageBytes) {
                throw std::runtime_error("SSE 数据行超过 8 MiB。");
            }
            line_ += character;
            continue;
        }
        if (!line_.empty() && line_.back() == '\r') {
            line_.pop_back();
        }
        if (line_.empty()) {
            if (!data_.empty()) {
                data_.pop_back();
                if (!callback(event_, data_)) {
                    data_.clear();
                    event_ = "message";
                    return false;
                }
            }
            data_.clear();
            event_ = "message";
        } else if (line_.starts_with("event:")) {
            event_ = line_.substr(6);
            if (event_.starts_with(' ')) {
                event_.erase(0, 1);
            }
        } else if (line_.starts_with("id:")) {
            auto value = std::string_view(line_).substr(3);
            if (value.starts_with(' ')) {
                value.remove_prefix(1);
            }
            if (value.find('\0') == std::string_view::npos) {
                lastEventId_.assign(value);
            }
        } else if (line_.starts_with("retry:")) {
            auto value = std::string_view(line_).substr(6);
            if (value.starts_with(' ')) {
                value.remove_prefix(1);
            }
            std::uint32_t parsed = 0;
            const auto result = std::from_chars(value.data(), value.data() + value.size(), parsed);
            if (result.ec == std::errc{} && result.ptr == value.data() + value.size()) {
                retryMs_ = parsed;
            }
        } else if (line_.starts_with("data:")) {
            auto content = std::string_view(line_).substr(5);
            if (content.starts_with(' ')) {
                content.remove_prefix(1);
            }
            if (data_.size() + content.size() + 1 > MaxHttpMessageBytes) {
                throw std::runtime_error("SSE 消息超过 8 MiB。");
            }
            data_.append(content);
            data_ += '\n';
        }
        line_.clear();
    }
    return true;
}
} // namespace iotvpn
