#pragma once

#include <optional>
#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/features/vpn/wireguard/wireguard.config.h"

namespace service::vpn {

// Hub identity stored on the default network row. Key derivation is local
// computation; the row is the shared source for every Worker and instance.
class VpnHubKeyService final {
  public:
    static bool derivePublicKey(std::string_view privateKey, std::string& publicKey);

    static bool generateKeyPair(std::string& privateKey, std::string& publicKey);

    // The Hub private key must be a managed key: an all-zero key is public
    // knowledge and would let anyone impersonate the Hub.
    template <typename Context>
    static ruvia::task<std::optional<wireguard::HubConfig>> loadOrInitialize(Context& context, const wireguard::HubConfig& fallback);
};

} // namespace service::vpn
