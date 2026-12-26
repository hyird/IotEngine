#include "service/features/gb28181/sip/sip.protocol.h"

#include <array>
#include <cctype>
#include <charconv>
#include <chrono>
#include <initializer_list>
#include <memory>
#include <openssl/evp.h>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <unordered_map>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/borrowed_text.h>
#include <ruvia/crypto.h>
#include <ruvia/decimal_text.h>

namespace service::gb28181::sip {

namespace {

std::string md5Hex(const std::string& input) {
    std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
    unsigned int digestLength = 0;

    std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> context(EVP_MD_CTX_new(), &EVP_MD_CTX_free);
    if (!context ||
        EVP_DigestInit_ex(context.get(), EVP_md5(), nullptr) != 1 ||
        EVP_DigestUpdate(context.get(), input.data(), input.size()) != 1 ||
        EVP_DigestFinal_ex(context.get(), digest.data(), &digestLength) != 1) {
        throw std::runtime_error("MD5 digest computation failed");
    }

    return ruvia::encode_lower_hex(std::as_bytes(std::span(digest).first(digestLength)));
}

std::string hmacSha256Hex(std::string_view secret, std::string_view payload) {
    ruvia::sha256_digest digest;
    if (!ruvia::compute_hmac(ruvia::hmac_digest::sha256, secret, payload, digest)) {
        return {};
    }
    return ruvia::encode_lower_hex(digest);
}

std::unordered_map<std::string, std::string> parseDigestParams(std::string value) {
    constexpr auto prefix = "Digest ";
    if (value.rfind(prefix, 0) == 0) {
        value.erase(0, std::char_traits<char>::length(prefix));
    }

    std::unordered_map<std::string, std::string> params;
    std::string key;
    std::string current;
    bool inQuote = false;

    auto flush = [&]() {
        const auto equal = current.find('=');
        if (equal == std::string::npos) {
            current.clear();
            return;
        }
        auto name = current.substr(0, equal);
        auto parsedValue = current.substr(equal + 1);
        while (!name.empty() && std::isspace(static_cast<unsigned char>(name.front()))) {
            name.erase(name.begin());
        }
        while (!name.empty() && std::isspace(static_cast<unsigned char>(name.back()))) {
            name.pop_back();
        }
        if (parsedValue.size() >= 2 && parsedValue.front() == '"' && parsedValue.back() == '"') {
            parsedValue = parsedValue.substr(1, parsedValue.size() - 2);
        }
        params[name] = parsedValue;
        current.clear();
    };

    for (char c : value) {
        if (c == '"') {
            inQuote = !inQuote;
        }
        if (c == ',' && !inQuote) {
            flush();
            continue;
        }
        current.push_back(c);
    }
    flush();

    return params;
}

std::optional<std::int64_t> nonceTimestamp(std::string_view nonce, std::string_view secret) {
    const auto first = nonce.find('.');
    const auto second =
        first == std::string_view::npos ? std::string_view::npos
                                        : nonce.find('.', first + 1);
    if (first == std::string_view::npos || second == std::string_view::npos) {
        return std::nullopt;
    }
    const auto payload = nonce.substr(0, second);
    const auto signature = nonce.substr(second + 1);
    const auto expected = hmacSha256Hex(secret, payload);
    if (!ruvia::constant_time_bytes_equal(signature, expected)) {
        return std::nullopt;
    }
    std::int64_t timestamp{};
    const auto parsed =
        std::from_chars(nonce.data(), nonce.data() + first, timestamp, 16);
    if (parsed.ec != std::errc{} || parsed.ptr != nonce.data() + first) {
        return std::nullopt;
    }
    return timestamp;
}

std::string_view trim(std::string_view value) {
    while (!value.empty() && std::isspace(static_cast<unsigned char>(value.front()))) {
        value.remove_prefix(1);
    }
    while (!value.empty() && std::isspace(static_cast<unsigned char>(value.back()))) {
        value.remove_suffix(1);
    }
    return value;
}

std::string_view takeLine(std::string_view& lines) {
    const auto end = lines.find('\n');
    auto line = lines.substr(0, end);
    lines.remove_prefix(end == std::string_view::npos ? lines.size() : end + 1);
    if (line.ends_with('\r')) {
        line.remove_suffix(1);
    }
    return line;
}

// Framing and decoding must agree on both spellings and duplicate lengths.
// While framing, inspect the borrowed head without materializing any fields.
std::optional<std::size_t> parseFields(std::string_view lines, std::size_t implicitLength, SipMessage* message) {
    std::optional<std::size_t> contentLength;
    while (!lines.empty()) {
        const auto line = takeLine(lines);
        const auto colon = line.find(':');
        if (colon == std::string_view::npos) {
            continue;
        }
        const auto name = trim(line.substr(0, colon));
        const auto value = trim(line.substr(colon + 1));
        if (ruvia::http_ascii_equals_ignore_case(name, "Content-Length") ||
            ruvia::http_ascii_equals_ignore_case(name, "l")) {
            const auto parsed = ruvia::parse_integer<std::size_t>(value);
            if (!parsed || (contentLength && *contentLength != *parsed)) {
                return std::nullopt;
            }
            contentLength = parsed;
        }
        if (message) {
            message->headers[ruvia::http_ascii_lowercase(name)].assign(value);
        }
    }
    return contentLength.value_or(implicitLength);
}

std::string sipUriHost(std::string_view host) {
    if (host.find(':') != std::string_view::npos && !host.starts_with('[')) {
        return "[" + std::string(host) + "]";
    }
    return std::string(host);
}

void appendAll(std::string& output, std::initializer_list<std::string_view> parts) {
    for (const auto part : parts) {
        output += part;
    }
}

} // namespace

std::string DigestAuth::makeNonce(const std::string& secret) {
    std::array<std::byte, 16> bytes;
    if (!ruvia::fill_random_bytes(bytes)) {
        throw std::runtime_error("Unable to create SIP digest nonce");
    }

    const auto timestamp =
        std::chrono::duration_cast<std::chrono::seconds>(
            std::chrono::system_clock::now().time_since_epoch()
        )
            .count();
    std::string value;
    value.reserve(16 + 1 + bytes.size() * 2 + 1 + 64);
    char hexTime[24];
    const auto [end, ec] = std::to_chars(hexTime, hexTime + sizeof(hexTime), static_cast<std::uint64_t>(timestamp), 16);
    if (ec == std::errc{}) {
        value.append(hexTime, static_cast<std::size_t>(end - hexTime));
    }
    value.push_back('.');
    ruvia::append_lower_hex(value, bytes);
    value.push_back('.');
    value.append(hmacSha256Hex(secret, std::string_view(value.data(), value.size() - 1)));
    return value;
}

std::optional<DigestAuth::Proof>
DigestAuth::verifyRegister(const SipMessage& message, const std::string& realm, const std::string& password, const std::string& nonceSecret, int nonceTtlSeconds) {
    const auto authorization = message.header("Authorization");
    if (authorization.empty() || nonceTtlSeconds <= 0) {
        return std::nullopt;
    }

    const auto params = parseDigestParams(authorization);
    const auto username = params.find("username");
    const auto response = params.find("response");
    const auto nonce = params.find("nonce");
    const auto uri = params.find("uri");

    if (username == params.end() || response == params.end() ||
        nonce == params.end() || uri == params.end() ||
        uri->second != message.requestUri) {
        return std::nullopt;
    }
    if (const auto suppliedRealm = params.find("realm");
        suppliedRealm != params.end() && suppliedRealm->second != realm) {
        return std::nullopt;
    }

    const auto issuedAt = nonceTimestamp(nonce->second, nonceSecret);
    const auto now =
        std::chrono::duration_cast<std::chrono::seconds>(
            std::chrono::system_clock::now().time_since_epoch()
        )
            .count();
    if (!issuedAt || *issuedAt > now + 5 || now - *issuedAt > nonceTtlSeconds) {
        return std::nullopt;
    }

    const auto ha1 = md5Hex(username->second + ":" + realm + ":" + password);
    const auto ha2 = md5Hex(message.method + ":" + uri->second);

    const auto qop = params.find("qop");
    std::string expected;
    std::uint32_t nonceCount = 1;
    if (qop != params.end()) {
        const auto nc = params.find("nc");
        const auto cnonce = params.find("cnonce");
        if (qop->second != "auth" || nc == params.end() || cnonce == params.end()) {
            return std::nullopt;
        }
        const auto parsed = std::from_chars(nc->second.data(), nc->second.data() + nc->second.size(), nonceCount, 16);
        if (parsed.ec != std::errc{} ||
            parsed.ptr != nc->second.data() + nc->second.size() ||
            nonceCount == 0) {
            return std::nullopt;
        }
        expected = md5Hex(ha1 + ":" + nonce->second + ":" + nc->second + ":" + cnonce->second + ":" + qop->second + ":" + ha2);
    } else {
        expected = md5Hex(ha1 + ":" + nonce->second + ":" + ha2);
    }

    if (!ruvia::constant_time_bytes_equal(expected, response->second)) {
        return std::nullopt;
    }
    return Proof{
        .nonce = nonce->second,
        .username = username->second,
        .nonceCount = nonceCount,
    };
}

DigestReplay::Decision DigestReplay::check(const DigestAuth::Proof& proof, int ttlSeconds) {
    auto key = proof.nonce + '\n' + proof.username;
    const std::lock_guard lock(mutex_);
    const auto now = std::chrono::steady_clock::now();
    while (!expirations_.empty() && expirations_.front().first <= now) {
        counts_.erase(expirations_.front().second);
        expirations_.pop_front();
    }
    if (const auto it = counts_.find(key); it != counts_.end()) {
        if (proof.nonceCount <= it->second) {
            return Decision::Replay;
        }
        it->second = proof.nonceCount;
        return Decision::Accept;
    }
    if (counts_.size() >= 16384) {
        return Decision::Full;
    }
    counts_.emplace(key, proof.nonceCount);
    // Include the five seconds of clock skew and the inclusive final second
    // accepted by verifyRegister. Reuse does not extend the nonce lifetime.
    expirations_.emplace_back(now + std::chrono::seconds(ttlSeconds) + std::chrono::seconds(6), std::move(key));
    return Decision::Accept;
}

std::optional<std::size_t> SipMessage::tcpBodyLength(std::string_view head) {
    takeLine(head);
    return parseFields(head, 0, nullptr);
}

std::optional<SipMessage> SipMessage::parse(std::string_view raw) {
    const auto headerEnd = raw.find("\r\n\r\n");
    if (headerEnd == std::string_view::npos) {
        return std::nullopt;
    }

    SipMessage message;
    auto lines = raw.substr(0, headerEnd);
    message.startLine.assign(takeLine(lines));

    const auto nextToken = [](std::string_view& text) -> std::string_view {
        while (!text.empty() && std::isspace(static_cast<unsigned char>(text.front()))) {
            text.remove_prefix(1);
        }
        std::size_t pos = 0;
        while (pos < text.size() && !std::isspace(static_cast<unsigned char>(text[pos]))) {
            ++pos;
        }
        const auto token = text.substr(0, pos);
        text.remove_prefix(pos);
        return token;
    };
    std::string_view rest = message.startLine;
    if (rest.starts_with("SIP/2.0")) {
        const auto version = nextToken(rest);
        const auto status = nextToken(rest);
        const auto code = ruvia::parse_integer<int>(status);
        if (version != "SIP/2.0" || !code || *code < 100 || *code > 699) {
            return std::nullopt;
        }
        message.statusCode = *code;
        message.reasonPhrase = trim(std::string(rest));
    } else {
        const auto method = nextToken(rest);
        const auto requestUri = nextToken(rest);
        const auto version = nextToken(rest);
        const auto extra = nextToken(rest);
        if (method.empty() || requestUri.empty() || version != "SIP/2.0" || !extra.empty()) {
            return std::nullopt;
        }
        message.method.assign(method);
        message.requestUri.assign(requestUri);
    }

    if (message.method.empty() && message.statusCode == 0) {
        return std::nullopt;
    }

    const auto body = raw.substr(headerEnd + 4);
    if (parseFields(lines, body.size(), &message) != body.size()) {
        return std::nullopt;
    }
    message.body.assign(body);

    return message;
}

std::string SipMessage::header(const std::string& name) const {
    const auto iter = headers.find(ruvia::http_ascii_lowercase(name));
    if (iter == headers.end()) {
        return {};
    }
    return iter->second;
}

std::string SipRequestHead::serialize(std::string_view body) const {
    const auto platformAddress = sipUriHost(platformHost) + ":" + std::to_string(platformPort);
    std::string request;
    request.reserve(512 + subject.size() + body.size());
    appendAll(request, { method, " sip:", targetUser, "@", sipUriHost(targetHost), ":", std::to_string(targetPort), " SIP/2.0\r\n" });
    appendAll(request, { "Via: SIP/2.0/", transport, " ", platformAddress, ";branch=", branch, "\r\n" });
    appendAll(request, { "From: <sip:", platformId, "@", domain, ">;tag=", fromTag, "\r\n" });
    if (echoedTo) {
        appendAll(request, { "To: ", *echoedTo, "\r\n" });
    } else {
        appendAll(request, { "To: <sip:", targetUser, "@", domain, ">" });
        if (toTag) {
            appendAll(request, { ";tag=", *toTag });
        }
        request += "\r\n";
    }
    appendAll(request, { "Call-ID: ", callId, "\r\n", "CSeq: ", std::to_string(cseq), " ", method, "\r\n" });
    if (contact) {
        appendAll(request, { "Contact: <sip:", platformId, "@", platformAddress, ">\r\n" });
    }
    request += "Max-Forwards: 70\r\n";
    if (!subject.empty()) {
        appendAll(request, { "Subject: ", subject, "\r\n" });
    }
    request += "User-Agent: gb28181-platform-cpp\r\n";
    if (!contentType.empty()) {
        appendAll(request, { "Content-Type: ", contentType, "\r\n" });
    }
    appendAll(request, { "Content-Length: ", std::to_string(body.size()), "\r\n\r\n", body });
    return request;
}

} // namespace service::gb28181::sip
