#pragma once

#include "service/modules/protocol/protocol.types.h"

namespace service::protocol {

class ProtocolExpressionService final {
  public:
    static ExpressionTestResult testExpression(const ExpressionTestBody& body);
    static ExpressionValidateResult validateExpression(const ExpressionValidateBody& body);
};

} // namespace service::protocol
