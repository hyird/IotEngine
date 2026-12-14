#include "ipc.h"
#include "win32.h"
#include <sddl.h>
#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <limits>
#include <mutex>
#include <thread>
#include <vector>

namespace iotvpn {
namespace {
using Deadline = std::chrono::steady_clock::time_point;
struct FrameText {
    std::string value;
    ~FrameText() { SecureZeroMemory(value.data(), value.size()); }
};

DWORD waitIo(HANDLE file, OVERLAPPED& operation, Deadline deadline, std::stop_token stop) {
    std::stop_callback cancel(stop, [&] {
        CancelIoEx(file, &operation);
    });
    const DWORD timeout = deadline == Deadline::max() ? INFINITE : static_cast<DWORD>(std::clamp<std::int64_t>(std::chrono::ceil<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now()).count(), 0, INFINITE - 1));
    const auto result = WaitForSingleObject(operation.hEvent, timeout);
    if (result != WAIT_OBJECT_0) {
        const auto error = GetLastError();
        CancelIoEx(file, &operation);
        DWORD ignored = 0;
        GetOverlappedResult(file, &operation, &ignored, TRUE);
        if (result == WAIT_TIMEOUT) {
            throw std::runtime_error("Local service request timed out");
        }
        win32Error("Cannot wait for local service I/O", error);
    }
    DWORD count = 0;
    if (!GetOverlappedResult(file, &operation, &count, FALSE)) win32Error("Local service I/O failed");
    return count;
}
DWORD transfer(HANDLE pipe, void* bytes, DWORD size, bool write, Deadline deadline, std::stop_token stop) {
    Handle ready(CreateEventW(nullptr, TRUE, FALSE, nullptr));
    if (!ready) win32Error("Cannot create local I/O event");
    OVERLAPPED operation{}; operation.hEvent = ready.value;
    DWORD count = 0;
    const BOOL success = write ? WriteFile(pipe, bytes, size, &count, &operation) : ReadFile(pipe, bytes, size, &count, &operation);
    if (!success && GetLastError() != ERROR_IO_PENDING) win32Error("Local service communication failed");
    return success ? count : waitIo(pipe, operation, deadline, stop);
}
class PipeFrameReader {
  public:
    ~PipeFrameReader() { SecureZeroMemory(buffer_, sizeof(buffer_)); }

    Json read(HANDLE pipe, Deadline deadline, std::stop_token stop) {
        FrameText message;
        for (;;) {
            if (begin_ == end_) {
                begin_ = buffer_;
                const DWORD count = transfer(pipe, buffer_, sizeof(buffer_), false, deadline, stop);
                if (!count) {
                    win32Error("Local service closed its response", ERROR_BROKEN_PIPE);
                }
                end_ = buffer_ + count;
            }
            const auto newline = std::find(begin_, end_, '\n');
            const bool complete = newline != end_;
            message.value.append(begin_, newline);
            const auto next = complete ? newline + 1 : newline;
            SecureZeroMemory(begin_, next - begin_);
            begin_ = next;
            if (message.value.size() > MaxHttpMessageBytes) {
                throw std::runtime_error("Local service frame exceeds 8 MiB");
            }
            if (complete) {
                try {
                    return parseJson(message.value, MaxHttpMessageBytes);
                } catch (const Json::exception&) {
                    throw std::invalid_argument("本机服务消息格式无效。");
                }
            }
        }
    }

private:
    char buffer_[8192];
    char* begin_ = buffer_;
    char* end_ = buffer_;
};
void writeFrame(HANDLE pipe, const Json& value, Deadline deadline, std::stop_token stop = {}) {
    FrameText frame{value.dump()};
    auto& message = frame.value;
    if (message.size() > MaxHttpMessageBytes) throw std::runtime_error("Local service frame exceeds 8 MiB");
    message += '\n';
    std::size_t offset = 0;
    while (offset < message.size()) {
        const auto count = transfer(pipe, message.data() + offset, static_cast<DWORD>(message.size() - offset), true, deadline, stop);
        if (!count) throw std::runtime_error("Local service closed its request");
        offset += count;
    }
}
void verifyServer(HANDLE pipe, const wchar_t* serviceName) {
    ULONG serverPid = 0;
    if (!GetNamedPipeServerProcessId(pipe, &serverPid)) win32Error("Cannot verify local service");
    ServiceHandle manager(OpenSCManagerW(nullptr, nullptr, SC_MANAGER_CONNECT));
    if (!manager) win32Error("Cannot access Windows services");
    ServiceHandle service(OpenServiceW(manager.value, serviceName, SERVICE_QUERY_STATUS));
    if (!service) throw LocalServiceError("本机服务未安装。");
    SERVICE_STATUS_PROCESS status{}; DWORD needed = 0;
    if (!QueryServiceStatusEx(service.value, SC_STATUS_PROCESS_INFO, reinterpret_cast<BYTE*>(&status), sizeof(status), &needed))
        win32Error("Cannot identify local service");
    if (!status.dwProcessId || status.dwProcessId != serverPid) throw LocalServiceError("本机管道身份验证失败。");
}

Handle openPipe(PipeEndpoint endpoint, std::uint32_t timeoutMs, std::stop_token stop) {
    if (stop.stop_requested()) throw std::runtime_error("Operation cancelled");
    const auto connectDeadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(std::min<std::uint32_t>(timeoutMs, 10000));
    Handle pipe;
    for (;;) {
        if (stop.stop_requested()) throw std::runtime_error("Operation cancelled");
        const auto now = std::chrono::steady_clock::now();
        const auto remainingMs = now < connectDeadline
            ? static_cast<DWORD>(std::chrono::duration_cast<std::chrono::milliseconds>(connectDeadline - now).count())
            : DWORD{0};
        const DWORD waitSlice = std::clamp<DWORD>(remainingMs, 100, 1000);
        if (!WaitNamedPipeW(endpoint.pipe, waitSlice)) {
            const auto waitError = GetLastError();
            if (waitError == ERROR_SEM_TIMEOUT) {
                if (std::chrono::steady_clock::now() < connectDeadline) continue;
                throw std::runtime_error("本机服务正在处理其他请求，请稍后重试。");
            }
            throw LocalServiceError("本机服务尚未启动。");
        }
        pipe.reset(CreateFileW(endpoint.pipe, FILE_READ_DATA | FILE_WRITE_DATA | SYNCHRONIZE, 0, nullptr, OPEN_EXISTING,
            FILE_FLAG_OVERLAPPED | SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION, nullptr));
        if (pipe) break;
        const auto openError = GetLastError();
        if (openError == ERROR_PIPE_BUSY) {
            if (std::chrono::steady_clock::now() < connectDeadline) {
                std::this_thread::sleep_for(std::chrono::milliseconds(50));
                continue;
            }
            throw std::runtime_error("本机服务正在处理其他请求，请稍后重试。");
        }
        throw LocalServiceError("无法连接本机服务或当前用户没有访问权限。");
    }
    try { verifyServer(pipe.value, endpoint.service); }
    catch (const LocalServiceError&) { throw; }
    catch (const std::exception&) { throw LocalServiceError("无法验证本机服务身份。"); }
    return pipe;
}

Handle createPipe(PipeEndpoint endpoint, SECURITY_ATTRIBUTES& security, bool firstInstance, DWORD instances) {
    return Handle(CreateNamedPipeW(
        endpoint.pipe,
        PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED | (firstInstance ? FILE_FLAG_FIRST_PIPE_INSTANCE : 0),
        PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS,
        instances,
        65536,
        65536,
        0,
        &security
    ));
}

void acceptPipe(HANDLE pipe, std::stop_token stop) {
    Handle ready(CreateEventW(nullptr, TRUE, FALSE, nullptr));
    if (!ready) {
        win32Error("Cannot create pipe event");
    }
    OVERLAPPED operation{};
    operation.hEvent = ready.value;
    if (ConnectNamedPipe(pipe, &operation)) {
        return;
    }
    const auto error = GetLastError();
    if (error == ERROR_IO_PENDING) {
        waitIo(pipe, operation, Deadline::max(), stop);
    } else if (error != ERROR_PIPE_CONNECTED) {
        win32Error("Cannot accept local client", error);
    }
}

bool isPipeClosed(const std::system_error& error) {
    const auto code = error.code().value();
    return code == ERROR_BROKEN_PIPE || code == ERROR_NO_DATA || code == ERROR_PIPE_NOT_CONNECTED;
}

void publishPipeStream(HANDLE pipe, std::stop_token stop, const PipeStream& stream) {
    std::stop_source closed;
    std::stop_callback forwardStop(stop, [&] {
        closed.request_stop();
    });
    std::jthread watchClient([&](std::stop_token watchStop) {
        char unexpected = 0;
        try {
            transfer(pipe, &unexpected, 1, false, Deadline::max(), watchStop);
        } catch (const std::system_error& error) {
            if (!watchStop.stop_requested() && !isPipeClosed(error)) {
                OutputDebugStringA(error.what());
            }
        } catch (const std::exception& error) {
            if (!watchStop.stop_requested()) {
                OutputDebugStringA(error.what());
            }
        }
        closed.request_stop();
    });
    stream.publish(closed.get_token(), [pipe, token = closed.get_token()](const Json& state) {
        writeFrame(pipe, state, std::chrono::steady_clock::now() + std::chrono::seconds(10), token);
    });
}

void servePipeStream(Handle pipe, std::stop_token stop, const PipeStream& stream) {
    while (!stop.stop_requested()) {
        try {
            acceptPipe(pipe.value, stop);
            publishPipeStream(pipe.value, stop, stream);
        } catch (const std::system_error& error) {
            if (!stop.stop_requested() && !isPipeClosed(error) && error.code().value() != ERROR_OPERATION_ABORTED) {
                OutputDebugStringA(error.what());
            }
        } catch (const std::exception& error) {
            if (!stop.stop_requested()) {
                OutputDebugStringA(error.what());
            }
        }
        DisconnectNamedPipe(pipe.value);
    }
}
} // namespace

Json pipeRequest(PipeEndpoint endpoint, const Json& request, std::uint32_t timeoutMs, std::stop_token stop) {
    const auto pipe = openPipe(endpoint, timeoutMs, stop);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
    writeFrame(pipe.value, request, deadline, stop);
    auto response = PipeFrameReader{}.read(pipe.value, deadline, stop);
    // Tell the server the buffered response has been consumed before it disconnects.
    // Older controllers may close immediately; a failed acknowledgment does not invalidate a complete response.
    try {
        char acknowledged = 0;
        const auto ackDeadline = std::min(deadline, std::chrono::steady_clock::now() + std::chrono::seconds(2));
        transfer(pipe.value, &acknowledged, 1, true, ackDeadline, stop);
    } catch (...) { }
    return response;
}

void readPipeStream(PipeEndpoint endpoint, std::stop_token stop, const PipeFrameSink& receive) {
    const auto pipe = openPipe(endpoint, 3000, stop);
    PipeFrameReader reader;
    while (!stop.stop_requested()) {
        receive(reader.read(pipe.value, Deadline::max(), stop));
    }
}

void runPipeServer(PipeEndpoint endpoint, std::wstring_view owner, std::stop_token stop, const std::function<Json(const Json&)>& handler, const PipeStream* stream) {
    PSID ownerSid = nullptr;
    const std::wstring wideOwner(owner);
    if (!ConvertStringSidToSidW(wideOwner.c_str(), &ownerSid)) throw std::runtime_error("Invalid installed Windows owner");
    LocalFree(ownerSid);
    const auto sddl = L"D:P(D;;GA;;;NU)(A;;GA;;;SY)(A;;GA;;;BA)(A;;0x12019b;;;" + wideOwner + L")";
    PSECURITY_DESCRIPTOR descriptor = nullptr;
    if (!ConvertStringSecurityDescriptorToSecurityDescriptorW(sddl.c_str(), SDDL_REVISION_1, &descriptor, nullptr)) win32Error("Cannot secure local service");
    struct DescriptorGuard {
        PSECURITY_DESCRIPTOR ptr{};
        ~DescriptorGuard() { if (ptr) LocalFree(ptr); }
    } descriptorGuard{descriptor};
    SECURITY_ATTRIBUTES security{sizeof(SECURITY_ATTRIBUTES), descriptor, FALSE};
    constexpr DWORD kPipeInstances = 4;
    Handle pipe = createPipe(endpoint, security, true, kPipeInstances);
    if (!pipe) win32Error("Cannot create protected local service pipe");
    std::vector<std::jthread> streams;
    if (stream) {
        for (DWORD i = 0; i < kPipeInstances; ++i) {
            auto listener = createPipe(stream->endpoint, security, i == 0, kPipeInstances);
            if (!listener) {
                win32Error("Cannot create protected local service status pipe");
            }
            streams.emplace_back([listener = std::move(listener), stream](std::stop_token stop) mutable {
                servePipeStream(std::move(listener), stop, *stream);
            });
        }
    }
    while (!stop.stop_requested()) {
        if (!pipe) {
            pipe = createPipe(endpoint, security, false, kPipeInstances);
            if (!pipe) {
                std::mutex waitMutex;
                std::unique_lock waitLock(waitMutex);
                std::condition_variable_any waitCv;
                waitCv.wait_for(waitLock, stop, std::chrono::milliseconds(50), [] { return false; });
                continue;
            }
        }
        try {
            acceptPipe(pipe.value, stop);
            const auto readDeadline = std::chrono::steady_clock::now() + std::chrono::seconds(85);
            Json response;
            try {
                response = handler(PipeFrameReader{}.read(pipe.value, readDeadline, stop));
            }
            catch (const std::exception& exception) { response = { {"success", false}, {"message", exception.what()} }; }
            const auto writeDeadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
            writeFrame(pipe.value, response, writeDeadline, stop);
            // Also supports older clients: they close after reading, causing EOF here.
            // Never use unbounded FlushFileBuffers on a pipe owned by a GUI client.
            char acknowledged = 0;
            const auto ackDeadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
            transfer(pipe.value, &acknowledged, 1, false, ackDeadline, stop);
        } catch (...) {
            if (stop.stop_requested()) break;
            DisconnectNamedPipe(pipe.value);
            std::mutex waitMutex;
            std::unique_lock waitLock(waitMutex);
            std::condition_variable_any waitCv;
            waitCv.wait_for(waitLock, stop, std::chrono::milliseconds(50), [] { return false; });
            continue;
        }
        DisconnectNamedPipe(pipe.value);
    }
}

}
