#include <iostream>
#include <stdexcept>
#include <string>

#include <ruvia/test_app.h>

#include "service/common/security/secret_key.h"
#include "service/modules/open_access/external/history.service.h"
#include "service/modules/open_access/open_access.controller.h"

namespace {

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

void requireCommandAuthenticationBeforeBinding() {
    ruvia::test_app app;
    app.controllers<service::open_access::AccessController>();
    app.on_error([](ruvia::context& context, ruvia::http_error_view fallback) -> ruvia::task<ruvia::http_response> {
        const auto error = service::common::resolveError(context, fallback);
        co_return context.text(error.message(), { .status_ = error.status() });
    });
    auto request = ruvia::test_request::post("/open-api/device/command").json("{");
    const auto missing = app.dispatch(request);
    require(missing.status().value() == 401, "command body was parsed before authentication");
    request.append_header("X-Access-Key", "first").append_header("x-access-key", "second");
    const auto result = app.dispatch(request);
    require(result.status().value() == 401 && result.body() == "X-Access-Key 不能重复", "command accepted an ambiguous access key");
}

void requirePublicHistoryQueryShape() {
    const auto sql = service::open_access::ExternalHistoryService::query(
                         "00000000-0000-0000-0000-000000000001",
                         "2026-01-01T00:00:00Z",
                         "2026-01-02T00:00:00Z",
                         { 3, 20, 40 }
    )
                         .compile(ruvia::db_driver::postgresql)
                         .take_sql();
    for (const auto* fragment : { "device_data_acquisition", "device_data", "value_type", "value_bool", "to_jsonb", "jsonb_build_object", "iot_utc_timestamp", "deleted_at" }) {
        require(sql.find(fragment) != std::string::npos, "public device history SQL lost columnar schema or /api output shape");
    }
    require(sql.find("LIMIT ") != std::string::npos && sql.find("OFFSET ") != std::string::npos, "public device history SQL lost pagination");
}

void requirePersistedSecretAeadContracts() {
    constexpr std::string_view masterKey = "0123456789abcdef0123456789abcdef";
    constexpr std::string_view aad = "open_webhook:secret:00000000-0000-7000-8000-000000000010";
    require(service::common::encryptPersistedSecret(masterKey, aad, "").empty(), "empty plaintext must remain empty");
    require(service::common::decryptPersistedSecret(masterKey, aad, "").empty(), "empty stored value must decrypt to empty");

    const auto encrypted = service::common::encryptPersistedSecret(masterKey, aad, "webhook-hmac-secret-value");
    require(encrypted.starts_with("v1:") && encrypted.find("webhook-hmac-secret-value") == std::string::npos, "persisted secret must use AEAD ciphertext");
    require(service::common::decryptPersistedSecret(masterKey, aad, encrypted) == "webhook-hmac-secret-value", "AEAD secret round-trip failed");

    bool wrongAadRejected = false;
    try {
        (void)service::common::decryptPersistedSecret(masterKey, "open_webhook:secret:00000000-0000-7000-8000-000000000099", encrypted);
    } catch (const std::runtime_error&) {
        wrongAadRejected = true;
    }
    require(wrongAadRejected, "AEAD decryption must reject swapped record AAD");

    auto tampered = encrypted;
    tampered.back() = tampered.back() == 'A' ? 'B' : 'A';
    bool tamperedRejected = false;
    try {
        (void)service::common::decryptPersistedSecret(masterKey, aad, tampered);
    } catch (const std::runtime_error&) {
        tamperedRejected = true;
    }
    require(tamperedRejected, "AEAD decryption must fail closed on tampered ciphertext");
}

} // namespace

int main() {
    try {
        requireCommandAuthenticationBeforeBinding();
        requirePublicHistoryQueryShape();
        requirePersistedSecretAeadContracts();
        std::cout << "access service tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "access service test failed: " << error.what() << '\n';
        return 1;
    }
}
