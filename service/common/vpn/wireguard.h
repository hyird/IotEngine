#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/binary_text_encoding.h>

namespace service::common::wireguard {

// WireGuard Curve25519 keys travel as canonical base64 of 32 bytes: 43 symbols
// whose last one carries no padding bits, followed by one '='. This is the only
// key text codec shared by the VPN module, the VPN feature and the Edge projection.
inline constexpr std::size_t kKeySize = 32;
inline constexpr std::size_t kKeyTextSize = 44;

using Key = std::array<std::uint8_t, kKeySize>;

inline std::optional<Key> decodeKey(std::string_view text) noexcept {
    if (text.size() != kKeyTextSize || text.back() != '=') {
        return std::nullopt;
    }
    Key result{};
    if (ruvia::base64_decode(text, std::as_writable_bytes(std::span(result))) != kKeySize) {
        return std::nullopt;
    }
    return result;
}

// Text that the kernel interface can carry. Use it where an existing key must
// still be handled, such as removing a peer already present on the interface.
inline bool validKey(std::string_view text) noexcept {
    return decodeKey(text).has_value();
}

// A key that may be granted Hub access or used as the Hub identity. The all-zero
// key is a low-order Curve25519 point: as a peer key no handshake can ever
// complete, and as a private key it is publicly known.
inline bool validManagedKey(std::string_view text) noexcept {
    const auto key = decodeKey(text);
    return key && std::any_of(key->begin(), key->end(), [](auto byte) {
               return byte != 0;
           });
}

} // namespace service::common::wireguard
