import type { Sync } from '../sync.types';

export function toRuleDto(rule: Sync.RuleItem): Sync.RuleDto {
    return {
        name: rule.name,
        source_device_id: rule.source_device_id,
        source_point_id: rule.source_point_id,
        target_device_id: rule.target_device_id,
        target_point_id: rule.target_point_id,
        expression: rule.expression,
        deadband: rule.deadband,
        lower_limit: rule.lower_limit ?? null,
        upper_limit: rule.upper_limit ?? null,
        status: rule.status,
    };
}
