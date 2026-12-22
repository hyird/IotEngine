#include "service/config/schema.h"

#include "service/config/migrations/0001_initial.h"
#include "service/config/migrations/0002_outbox_delivery.h"
#include "service/config/migrations/0003_schema_cleanup.h"
#include "service/config/migrations/0004_durable_actions.h"
#include "service/config/migrations/0005_delivery_fences.h"
#include "service/config/migrations/0006_access_key_notifications.h"

namespace service::config {

// 已发布的迁移不可修改或重排。按版本追加同名迁移文件和条目。
const std::vector<ruvia::db_migration> kSchemaMigrations{
    migrations::initial(),
    migrations::outboxDelivery(),
    migrations::schemaCleanup(),
    migrations::durableActions(),
    migrations::deliveryFences(),
    migrations::accessKeyNotifications(),
};

} // namespace service::config
