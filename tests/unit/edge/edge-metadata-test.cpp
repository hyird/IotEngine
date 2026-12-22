#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>

#include "service/common/edge/edge.message.h"
#include "service/features/edge/metadata/metadata.protocol.h"

namespace metadata = service::edge::metadata;

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

int main() {
    try {
        const metadata::Device input{
            .linkId = "019fd9f6-4be5-7272-a194-9e571bce848d",
            .deviceCode = "REMOTE:IO:01",
            .protocol = "Modbus",
            .storagePolicy = "change",
            .onlineWindowMs = 300000,
            .storageIntervalSeconds = 600,
        };
        const auto encoded = metadata::encode(input);
        const auto decoded = metadata::decode(encoded);
        require(decoded.has_value(), "metadata round trip failed");
        require(decoded->linkId == input.linkId, "link id changed during metadata round trip");
        require(decoded->deviceCode == input.deviceCode, "device code changed during metadata round trip");
        require(decoded->protocol == input.protocol, "protocol changed during metadata round trip");
        require(decoded->storagePolicy == input.storagePolicy, "storage policy changed during metadata round trip");
        require(decoded->onlineWindowMs == input.onlineWindowMs, "online timeout changed during metadata round trip");
        require(decoded->storageIntervalSeconds == input.storageIntervalSeconds, "storage interval changed during metadata round trip");
        const auto legacy = metadata::decode("1:a1:b1:c6:change6:300000");
        require(legacy.has_value() && legacy->storageIntervalSeconds == 0, "metadata written before storage intervals was not decoded as unlimited");
        require(!metadata::decode("1:a1:b1:c6:change6:3000005:86401").has_value() && !metadata::decode("1:a1:b1:c6:change6:3000002:-1").has_value(), "metadata decoder accepted an invalid storage interval");
        require(!metadata::decode(encoded + "trailing").has_value(), "metadata decoder accepted trailing bytes");
        require(!metadata::decode("1:a1:b1:c1:01:0").has_value(), "metadata decoder accepted invalid timing values");
        require(!metadata::decode("18446744073709551615:a").has_value(), "metadata decoder accepted an overflowing length");
        require(!metadata::decode("2:a").has_value(), "metadata decoder accepted a truncated field");
        require(!metadata::decode("1:a1:b1:c3:bad4:1000").has_value(), "metadata decoder accepted an invalid storage policy");
        const auto interval = [](std::string_view document) {
            return metadata::storageIntervalSeconds(ruvia::json_value::parse(document).value());
        };
        require(interval(R"({"storagePolicy":"change","storageIntervalSeconds":600,"points":[]})") == 600, "storage interval lost among protocol fields");
        require(interval(R"({"storageIntervalSeconds":9223372036854775807})") == 86400, "valid large storage interval was not capped");
        for (const auto invalid : { R"({})", R"({"storageIntervalSeconds":null})", R"({"storageIntervalSeconds":-1})", R"({"storageIntervalSeconds":"600"})", R"({"storageIntervalSeconds":600.0})", R"({"storageIntervalSeconds":9223372036854775808})", R"({"storageIntervalSeconds":1,"storageIntervalSeconds":2})" }) {
            require(interval(invalid) == 0, "invalid or absent interval did not default to unlimited storage");
        }
        for (std::size_t size = 0; size < 4096; ++size) {
            const std::string malformed(size, static_cast<char>('a' + size % 26));
            require(!metadata::decode(malformed).has_value(), "metadata decoder accepted an unframed payload");
        }
        require(service::message::edge::metadataKey("node") == "iot:edge:metadata:node", "metadata Redis key is unstable");
        std::cout << "edge metadata tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "edge metadata test failed: " << error.what() << '\n';
        return 1;
    }
}
