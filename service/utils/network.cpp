#include "service/utils/network.h"

#include <ruvia/decimal_text.h>
#include <ruvia/dns_resolver.h>

namespace service::utils::network {

std::string formatIpv4(std::uint32_t address) {
    return ruvia::ip_address::ipv4({
                                       static_cast<std::uint8_t>(address >> 24U),
                                       static_cast<std::uint8_t>(address >> 16U),
                                       static_cast<std::uint8_t>(address >> 8U),
                                       static_cast<std::uint8_t>(address),
                                   })
        .to_string();
}

std::string Ipv4Cidr::text() const {
    return formatIpv4(network) + "/" + std::to_string(prefix);
}

std::optional<std::uint32_t> parseIpv4(std::string_view input) noexcept {
    const auto address = ruvia::ip_address::try_parse(input);
    return address ? address->ipv4_uint32() : std::nullopt;
}

std::optional<Ipv4Cidr> parseCidr(std::string_view input, std::uint8_t minPrefix, std::uint8_t maxPrefix) noexcept {
    const auto slash = input.find('/');
    if (slash == std::string_view::npos || input.find('/', slash + 1) != std::string_view::npos) {
        return std::nullopt;
    }
    const auto address = parseIpv4(input.substr(0, slash));
    if (!address) {
        return std::nullopt;
    }
    const auto prefix = ruvia::parse_integer<std::uint8_t>(input.substr(slash + 1));
    if (!prefix || *prefix < minPrefix || *prefix > maxPrefix) {
        return std::nullopt;
    }
    const auto mask = *prefix == 0 ? 0U : (0xffffffffU << (32U - *prefix));
    if ((*address & mask) != *address) {
        return std::nullopt;
    }
    return Ipv4Cidr{ *address, *prefix };
}

std::optional<Ipv4Cidr> networkCidr(std::string_view address, std::int64_t prefix) noexcept {
    if (prefix < 1 || prefix > 30) {
        return std::nullopt;
    }
    const auto parsed = parseIpv4(address);
    if (!parsed) {
        return std::nullopt;
    }
    const auto bits = static_cast<std::uint8_t>(prefix);
    const auto mask = 0xffffffffU << (32U - bits);
    const auto network = *parsed & mask;
    if (*parsed == network || *parsed == (network | ~mask)) {
        return std::nullopt;
    }
    return Ipv4Cidr{ network, bits };
}

std::optional<std::uint32_t> hostAddress(const Ipv4Cidr& network, std::uint32_t offset) noexcept {
    if (offset >= network.size()) {
        return std::nullopt;
    }
    return network.network + offset;
}

bool isPrivateIpv4(const Ipv4Cidr& cidr) noexcept {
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

std::optional<std::string_view> endpointHost(const ruvia::http_authority_view& authority) noexcept {
    const auto host = authority.host();
    if (authority.host_kind() == ruvia::http_host_kind::ipv6) {
        return host.substr(1, host.size() - 2);
    }
    if (authority.host_kind() == ruvia::http_host_kind::ipv4 || ruvia::is_valid_dns_host(host)) {
        return host;
    }
    return std::nullopt;
}

bool isAllowedOutboundAddress(const ruvia::ip_address& address, bool allowPrivate) noexcept {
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

bool isAllowedOutboundAddress(std::string_view ipLiteral, bool allowPrivate) noexcept {
    const auto parsed = ruvia::ip_address::try_parse(ipLiteral);
    if (!parsed) {
        return false;
    }
    return isAllowedOutboundAddress(*parsed, allowPrivate);
}

} // namespace service::utils::network
