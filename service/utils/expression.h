#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include <ruvia/function_ref.h>

namespace service::utils {

using ExprValue = std::variant<bool, std::int64_t, std::uint64_t, double, std::string>;

// Bounded, side-effect-free numeric expressions. No scripts or external calls.
// Function level 1 is the original library every derived-point capable EdgeNode
// evaluates; level 2 adds the extended library. Firmware reports the level it
// implements, so the levels and every function's semantics are a wire contract
// (docs/native_points.md).
class Expression final {
  public:
    static constexpr unsigned kBasicFunctionLevel = 1;
    static constexpr unsigned kExtendedFunctionLevel = 2;

    explicit Expression(std::string_view text);

    [[nodiscard]] const std::vector<std::string>& variables() const;

    // Constant names (true, false, pi) are reserved: they never parse as variables,
    // so they cannot name a variable binding.
    [[nodiscard]] static bool reservedName(std::string_view name);

    // Lowest function level able to evaluate this expression.
    [[nodiscard]] unsigned requiredFunctionLevel() const;

    // Functions and constants needing a level above `level`, in order of first
    // use; the two-argument round is named "round(a, n)".
    [[nodiscard]] std::vector<std::string_view> functionsAbove(unsigned level) const;

    [[nodiscard]] double evaluate(ruvia::function_ref<double(std::string_view)> resolve) const;

    [[nodiscard]] ExprValue evaluateValue(ruvia::function_ref<ExprValue(std::string_view)> resolve) const;

  private:
    struct Impl;
    std::shared_ptr<const Impl> impl_;
};

} // namespace service::utils
