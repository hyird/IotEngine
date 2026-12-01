#pragma once
#include <string>

namespace iotvpn {
struct ServiceRepairResult {
    bool succeeded = false;
    bool cancelled = false;
    std::string message;
};
ServiceRepairResult repairLocalService();
}
