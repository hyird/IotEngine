#pragma once
#include "json.h"
#include <functional>
#include <stdexcept>
#include <stop_token>
#include <string>
namespace iotvpn {
struct LocalServiceError : std::runtime_error {
    using std::runtime_error::runtime_error;
};
struct PipeEndpoint {
    const wchar_t* service;
    const wchar_t* pipe;
};
Json pipeRequest(PipeEndpoint endpoint, const Json& request, std::uint32_t timeoutMs = 90000, std::stop_token stop = {});
void runPipeServer(PipeEndpoint endpoint, std::wstring_view owner, std::stop_token stop, const std::function<Json(const Json&)>& handler);
}
