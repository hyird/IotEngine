#pragma once

#include <tuple>
#include <type_traits>

#include <ruvia/entity_interop.h>

namespace service::common {

// apply_model_patch 会把补丁中出现的所有列都标脏，即便目标值与库中当前值完全相同。
// 对比当前实体并重置未发生变化的列，消除无意义的 UPDATE 写放大。
template <ruvia::writable_entity Entity>
void discardUnchangedColumns(Entity& patch, const Entity& current) {
    const auto compare = [&]<typename Column>() {
        constexpr auto name = Column::name;
        if (!patch.template is_set<name>()) {
            return;
        }
        if (patch.template is_null<name>()
                ? current.template is_null<name>()
                : current.template has_value<name>() && patch.template get<name>() == current.template get<name>()) {
            patch.template reset<name>();
        }
    };
    [&]<typename... Columns>(std::type_identity<std::tuple<Columns...>>) {
        (compare.template operator()<Columns>(), ...);
    }(std::type_identity<typename Entity::columns_type>{});
}

} // namespace service::common
