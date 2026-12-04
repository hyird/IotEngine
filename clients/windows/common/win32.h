#pragma once
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <winsvc.h>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>

namespace iotvpn {
[[noreturn]] inline void win32Error(const char* action, DWORD code = GetLastError()) {
    if (code >= 12000 && code <= 12199) {
        wchar_t buffer[512]{};
        const HMODULE winhttp = GetModuleHandleW(L"winhttp.dll");
        const DWORD length = winhttp
            ? FormatMessageW(FORMAT_MESSAGE_FROM_HMODULE | FORMAT_MESSAGE_IGNORE_INSERTS, winhttp, code, 0, buffer, 512, nullptr)
            : 0;
        if (length > 0) {
            int utf8Size = WideCharToMultiByte(CP_UTF8, 0, buffer, static_cast<int>(length), nullptr, 0, nullptr, nullptr);
            std::string detail(utf8Size > 0 ? static_cast<std::size_t>(utf8Size) : 0, '\0');
            if (utf8Size > 0) WideCharToMultiByte(CP_UTF8, 0, buffer, static_cast<int>(length), detail.data(), utf8Size, nullptr, nullptr);
            while (!detail.empty() && (detail.back() == '\r' || detail.back() == '\n' || detail.back() == ' ')) detail.pop_back();
            throw std::runtime_error(std::string(action) + ": " + detail + " (" + std::to_string(code) + ")");
        }
        throw std::runtime_error(std::string(action) + " (WinHTTP " + std::to_string(code) + ")");
    }
    throw std::system_error(static_cast<int>(code), std::system_category(), action);
}
struct Handle {
    HANDLE value = INVALID_HANDLE_VALUE;
    Handle() = default;
    explicit Handle(HANDLE handle) : value(handle) {}
    ~Handle() { if (value && value != INVALID_HANDLE_VALUE) CloseHandle(value); }
    Handle(const Handle&) = delete;
    Handle& operator=(const Handle&) = delete;
    Handle(Handle&& other) noexcept : value(std::exchange(other.value, INVALID_HANDLE_VALUE)) {}
    Handle& operator=(Handle&& other) noexcept {
        if (this != &other) {
            reset(std::exchange(other.value, INVALID_HANDLE_VALUE));
        }
        return *this;
    }
    void reset(HANDLE handle = INVALID_HANDLE_VALUE) noexcept {
        if (value && value != INVALID_HANDLE_VALUE) CloseHandle(value);
        value = handle;
    }
    explicit operator bool() const { return value && value != INVALID_HANDLE_VALUE; }
};
struct ServiceHandle {
    SC_HANDLE value = nullptr;
    explicit ServiceHandle(SC_HANDLE handle) : value(handle) {}
    ~ServiceHandle() { if (value) CloseServiceHandle(value); }
    ServiceHandle(const ServiceHandle&) = delete;
    ServiceHandle& operator=(const ServiceHandle&) = delete;
    explicit operator bool() const { return value != nullptr; }
};
struct SecretStringGuard {
    std::string& value;
    ~SecretStringGuard() {
        if (!value.empty()) SecureZeroMemory(value.data(), value.size());
    }
};
}
