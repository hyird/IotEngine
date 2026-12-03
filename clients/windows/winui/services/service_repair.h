#pragma once
#include <stop_token>
#include <string>

namespace iotvpn {
struct ServiceRepairResult {
    bool succeeded = false;
    bool cancelled = false;
    std::string message;
};
ServiceRepairResult repairLocalService(std::stop_token stop = {});
}
