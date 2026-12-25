#pragma once

#include "service/common/http/http.h"
#include "service/modules/protocol/protocol.types.h"

namespace service::protocol {

class ProtocolExpressionService final {
  public:
    static service::common::Result<ExpressionTestResult> testExpression(const ExpressionTestBody& body);
    static service::common::Result<ExpressionValidateResult> validateExpression(const ExpressionValidateBody& body);
};

} // namespace service::protocol
