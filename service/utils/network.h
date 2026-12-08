#pragma once

#include <charconv>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/ip_address.h>

namespace service::utils::network {

[[nodiscard]] inline std::string formatIpv4(std::uint32_t address) {
    return std::to_string((address >> 24U) & 0xffU) + "." +
        std::to_string((address >> 16U) & 0xffU) + "." +
        std::to_string((address >> 8U) & 0xffU) + "." +
        std::to_string(address & 0xffU);
}

struct Ipv4Cidr final {
    std::uint32_t network{};
    std::uint8_t prefix{};

    bool operator==(const Ipv4Cidr&) const = default;

    [[nodiscard]] std::uint32_t size() const noexcept {
        return (prefix == 0 || prefix > 32) ? 0U : (1U << (32U - prefix));
    }

    [[nodiscard]] bool contains(std::uint32_t address) const noexcept {
        if (prefix == 0) {
            return true;
        }
        if (prefix > 32) {
            return false;
        }
        const auto mask = 0xffffffffU << (32U - prefix);
        return (address & mask) == network;
    }

    [[nodiscard]] bool overlaps(const Ipv4Cidr& other) const noexcept {
        return contains(other.network) || other.contains(network);
    }

    [[nodiscard]] std::string text() const {
        return formatIpv4(network) + "/" + std::to_string(prefix);
    }
};

inline std::optional<std::uint32_t> parseIpv4(std::string_view input) noexcept {
    std::uint32_t result{};
    for (int part = 0; part < 4; ++part) {
        const auto dot = input.find('.');
        const auto token = input.substr(0, dot);
        unsigned value{};
        const auto [end, error] =
            std::from_chars(token.data(), token.data() + token.size(), value);
        if (token.empty() || error != std::errc{} || end != token.data() + token.size() ||
            value > 255U || (token.size() > 1 && token.front() == '0')) {
            return std::nullopt;
        }
        result = (result << 8U) | value;
        if (part == 3) {
            return dot == std::string_view::npos ? std::optional(result) : std::nullopt;
        }
        if (dot == std::string_view::npos) {
            return std::nullopt;
        }
        input.remove_prefix(dot + 1);
    }
    return std::nullopt;
}

inline std::optional<Ipv4Cidr> parseCidr(std::string_view input, std::uint8_t minPrefix = 1, std::uint8_t maxPrefix = 32) noexcept {
    const auto slash = input.find('/');
    if (slash == std::string_view::npos || input.find('/', slash + 1) != std::string_view::npos) {
        return std::nullopt;
    }
    const auto address = parseIpv4(input.substr(0, slash));
    if (!address) {
        return std::nullopt;
    }
    unsigned prefix{};
    const auto prefixText = input.substr(slash + 1);
    const auto [end, error] =
        std::from_chars(prefixText.data(), prefixText.data() + prefixText.size(), prefix);
    if (prefixText.empty() || error != std::errc{} ||
        end != prefixText.data() + prefixText.size() || prefix < minPrefix ||
        prefix > maxPrefix) {
        return std::nullopt;
    }
    const auto mask = prefix == 0 ? 0U : (0xffffffffU << (32U - prefix));
    if ((*address & mask) != *address) {
        return std::nullopt;
    }
    return Ipv4Cidr{ *address, static_cast<std::uint8_t>(prefix) };
}

inline std::optional<Ipv4Cidr> networkCidr(std::string_view address, std::uint8_t prefix) noexcept {
    if (prefix == 0 || prefix > 30) {
        return std::nullopt;
    }
    const auto parsed = parseIpv4(address);
    if (!parsed) {
        return std::nullopt;
    }
    const auto mask = 0xffffffffU << (32U - prefix);
    return Ipv4Cidr{ *parsed & mask, prefix };
}

inline std::optional<std::uint32_t> hostAddress(const Ipv4Cidr& network, std::uint32_t offset) noexcept {
    if (offset >= network.size()) {
        return std::nullopt;
    }
    return network.network + offset;
}

inline bool isPrivateIpv4(const Ipv4Cidr& cidr) noexcept {
    if (cidr.prefix < 8 || cidr.prefix > 32) {
        return false;
    }
    const auto private10 = Ipv4Cidr{ 0x0a000000U, 8 };
    const auto private172 = Ipv4Cidr{ 0xac100000U, 12 };
    const auto private192 = Ipv4Cidr{ 0xc0a80000U, 16 };
    const auto last = cidr.network + cidr.size() - 1U;
    return (private10.contains(cidr.network) && private10.contains(last)) ||
        (private172.contains(cidr.network) && private172.contains(last)) ||
        (private192.contains(cidr.network) && private192.contains(last));
}

enum class AuthorityError : std::uint8_t {
    None = 0,
    EmptyAuthority,
    UnclosedIpv6,
    InvalidPort,
    EmptyHost,
};

struct HostPort final {
    std::string host;
    std::string port;
};

[[nodiscard]] inline AuthorityError parseAuthority(
    std::string_view authority,
    std::string_view defaultPort,
    HostPort& output
) {
    if (authority.empty() || authority.find('@') != std::string_view::npos) {
        return AuthorityError::EmptyAuthority;
    }
    output.port.assign(defaultPort);
    std::string_view explicitPort;
    if (authority.front() == '[') {
        const auto closing = authority.find(']');
        if (closing == std::string_view::npos) {
            return AuthorityError::UnclosedIpv6;
        }
        output.host.assign(authority.substr(1, closing - 1));
        if (closing + 1 < authority.size()) {
            if (authority[closing + 1] != ':') {
                return AuthorityError::InvalidPort;
            }
            explicitPort = authority.substr(closing + 2);
            if (explicitPort.empty()) {
                return AuthorityError::InvalidPort;
            }
        }
    } else if (const auto colon = authority.rfind(':'); colon != std::string_view::npos) {
        output.host.assign(authority.substr(0, colon));
        explicitPort = authority.substr(colon + 1);
        if (explicitPort.empty()) {
            return AuthorityError::InvalidPort;
        }
    } else {
        output.host.assign(authority);
    }
    if (output.host.empty()) {
        return AuthorityError::EmptyHost;
    }
    if (!explicitPort.empty()) {
        unsigned value = 0;
        const auto [end, error] =
            std::from_chars(explicitPort.data(), explicitPort.data() + explicitPort.size(), value);
        if (error != std::errc{} || end != explicitPort.data() + explicitPort.size() || value == 0 || value > 65535) {
            return AuthorityError::InvalidPort;
        }
        output.port = std::to_string(value);
    }
    return AuthorityError::None;
}

// Rejects SSRF-risk targets (unspecified/0.0.0.0/8, link-local metadata 169.254/16 & fe80::/10,
// multicast, scoped IPv6) and restricts private/loopback/CGNAT/ULA unless `allowPrivate` is true.
[[nodiscard]] inline bool isAllowedOutboundAddress(const ruvia::ip_address& address, bool allowPrivate) noexcept {
    if (address.scope_id() != 0) {
        return false;
    }
    const auto normalized = address.normalized_ipv4();
    if (normalized.is_link_local() || normalized.is_multicast()) {
        return false;
    }
    if (normalized.family() == ruvia::ip_address_family::ipv4) {
        if (normalized.bytes()[0] == 0) {
            return false;
        }
    } else {
        bool allZero = true;
        for (const auto byte : normalized.bytes()) {
            if (byte != 0) {
                allZero = false;
                break;
            }
        }
        if (allZero) {
            return false;
        }
    }
    if (allowPrivate) {
        return true;
    }
    return normalized.is_public_unicast();
}

[[nodiscard]] inline bool isAllowedOutboundAddress(std::string_view ipLiteral, bool allowPrivate) noexcept {
    const auto parsed = ruvia::ip_address::try_parse(ipLiteral);
    if (!parsed) {
        return false;
    }
    return isAllowedOutboundAddress(*parsed, allowPrivate);
}

} // namespace service::utils::network
