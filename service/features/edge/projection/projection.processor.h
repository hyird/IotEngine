#pragma once

#include <cstdint>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/features/edge/acquisition/acquisition.processor.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/gateway/gateway.types.h"
#include "service/features/edge/projection/projection.types.h"

namespace service::edge::projection {

// 在接入 Worker 的会话协程上处理一条上行报文。返回的样本由调用方提交，提交后才能确认。
class EdgeProjector final {
  public:
    static ruvia::task<Projected> project(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, acquisition::NodeAcquisition& node, const pb::Envelope& envelope);

    // 节点报告的配置版本与平台不一致时重发或重建。
    static ruvia::task<void> recoverConfiguration(ruvia::upgraded_context& context, acquisition::NodeAcquisition& node);

  private:
    static ruvia::task<Projected> projectTelemetry(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, acquisition::NodeAcquisition& node, std::int64_t receivedAtMs, const pb::Envelope& envelope);
    static ruvia::task<Projected> projectCommandResult(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, acquisition::NodeAcquisition& node, std::int64_t receivedAtMs, const pb::Envelope& envelope);
    static ruvia::task<bool> ownsSession(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity);
};

} // namespace service::edge::projection
