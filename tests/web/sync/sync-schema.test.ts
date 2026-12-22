import { expect, test } from 'bun:test';

import { toRuleDto } from '../../../web/pages/sync/rules/rule_payload';
import { syncRuleSchema } from '../../../web/pages/sync/sync.schema';

const SOURCE_DEVICE = '00000000-0000-4000-8000-000000000001';
const TARGET_DEVICE = '00000000-0000-4000-8000-000000000002';
const TARGET_POINT = '00000000-0000-4000-8000-000000000003';
const input = {
    name: '温度同步',
    source_device_id: SOURCE_DEVICE,
    source_point_id: 'temperature',
    target_device_id: TARGET_DEVICE,
    target_point_id: TARGET_POINT,
};

function issuePaths(value: unknown) {
    const result = syncRuleSchema.safeParse(value);
    return result.success ? [] : result.error.issues.map((issue) => issue.path.join('.'));
}

test('省略公式、死区和状态时使用后端默认值并裁剪文本', () => {
    expect(
        syncRuleSchema.parse({ ...input, name: '  温度同步  ', source_point_id: ' temperature ' })
    ).toEqual({
        ...input,
        expression: 'x',
        deadband: 0,
        lower_limit: null,
        upper_limit: null,
        status: 'enabled',
    });
    expect(syncRuleSchema.parse({ ...input, expression: '   ', deadband: null }).expression).toBe(
        'x'
    );
    expect(syncRuleSchema.parse({ ...input, expression: '  x * 2  ' }).expression).toBe('x * 2');
});

test('编辑或切换启用状态时保留零限值、清空缺省限值且不回写命令状态', () => {
    const dto = syncRuleSchema.parse({ ...input, lower_limit: 0, deadband: 0.25 });
    const payload = toRuleDto({
        ...dto,
        id: 'rule-1',
        lower_limit: 0,
        upper_limit: undefined,
        source_device_name: '温度传感器',
        source_point_name: '温度',
        target_device_name: '控制器',
        target_point_name: '目标温度',
        created_at: '2026-01-01T00:00:00Z',
        updated_at: '2026-01-01T00:00:00Z',
        last_source_value: '-1',
        last_target_value: '0',
        last_observed_at: null,
        last_synced_at: null,
        sync_status: 'SUBMITTED',
        sync_error: '',
        clamped: true,
        command_id: 'cmd-1',
        command_status: 'AWAITING_RESULT',
        command_reason: '',
    });
    expect(payload).toEqual({ ...dto, lower_limit: 0, upper_limit: null });
});
test('接受合法规则与支持的公式函数', () => {
    const rule = {
        ...input,
        expression: 'if(x > 1e3 && !(x == 0), round(max(abs(x), 2.5) / 10), sqrt(min(x, 4)) % 3)',
        deadband: 0.5,
        lower_limit: -10,
        upper_limit: 10,
        status: 'disabled' as const,
    };
    expect(syncRuleSchema.parse(rule)).toEqual(rule);
    // 与后端一致：公式必须引用 x。
    expect(issuePaths({ ...input, expression: '1' })).toEqual(['expression']);
});

test('拒绝空名称、超长名称和非法设备点位', () => {
    expect(issuePaths({ ...input, name: '   ' })).toEqual(['name']);
    expect(issuePaths({ ...input, name: 'a'.repeat(129) })).toEqual(['name']);
    expect(issuePaths({ ...input, source_device_id: 'device-1' })).toEqual(['source_device_id']);
    expect(issuePaths({ ...input, source_point_id: '' })).toEqual(['source_point_id']);
    expect(issuePaths({ ...input, source_point_id: 'p'.repeat(65) })).toEqual(['source_point_id']);
    expect(issuePaths({ ...input, target_point_id: 'switch' })).toEqual(['target_point_id']);
    expect(issuePaths({ ...input, status: 'paused' })).toEqual(['status']);
});

test('拒绝负数或非有限死区', () => {
    expect(issuePaths({ ...input, deadband: -0.1 })).toEqual(['deadband']);
    expect(issuePaths({ ...input, deadband: Number.NaN })).toEqual(['deadband']);
    expect(issuePaths({ ...input, deadband: Number.POSITIVE_INFINITY })).toEqual(['deadband']);
    expect(issuePaths({ ...input, deadband: '1' })).toEqual(['deadband']);
});

test('拒绝同一设备的同一点位同时作为源和目标', () => {
    const sameDevice = { ...input, target_device_id: SOURCE_DEVICE };
    expect(syncRuleSchema.safeParse(sameDevice).success).toBe(true);
    expect(issuePaths({ ...sameDevice, source_point_id: TARGET_POINT })).toEqual([
        'target_point_id',
    ]);
    expect(syncRuleSchema.safeParse({ ...input, source_point_id: TARGET_POINT }).success).toBe(
        true
    );
});

test('公式只能引用变量 x 且不超过 512 个字符', () => {
    expect(issuePaths({ ...input, expression: 'x + y' })).toEqual(['expression']);
    expect(issuePaths({ ...input, expression: 'value * 2' })).toEqual(['expression']);
    expect(issuePaths({ ...input, expression: 'constructor(x)' })).toEqual(['expression']);
    expect(issuePaths({ ...input, expression: `x + 0.${'0'.repeat(507)}` })).toEqual([
        'expression',
    ]);
    expect(
        syncRuleSchema.safeParse({ ...input, expression: `x + 0.${'0'.repeat(506)}` }).success
    ).toBe(true);
    // 后端求值器最多 128 个节点。
    expect(issuePaths({ ...input, expression: `${'x+'.repeat(64)}x` })).toEqual(['expression']);
    expect(issuePaths({ ...input, expression: 'x +' })).toEqual(['expression']);
    const result = syncRuleSchema.safeParse({ ...input, expression: 'x + y + y' });
    expect(result.success ? '' : result.error.issues[0]?.message).toBe('未知变量 y，可用变量：x');
});

test('写入上下限可空，填写时必须为有限数且下限不大于上限', () => {
    expect(syncRuleSchema.parse({ ...input, lower_limit: 5 })).toMatchObject({
        lower_limit: 5,
        upper_limit: null,
    });
    expect(
        syncRuleSchema.parse({ ...input, upper_limit: 5, lower_limit: undefined })
    ).toMatchObject({ lower_limit: null, upper_limit: 5 });
    expect(syncRuleSchema.safeParse({ ...input, lower_limit: 3, upper_limit: 3 }).success).toBe(
        true
    );
    expect(issuePaths({ ...input, lower_limit: 4, upper_limit: 3 })).toEqual(['upper_limit']);
    expect(issuePaths({ ...input, lower_limit: Number.NaN })).toEqual(['lower_limit']);
    expect(issuePaths({ ...input, upper_limit: Number.NEGATIVE_INFINITY })).toEqual([
        'upper_limit',
    ]);
    expect(issuePaths({ ...input, upper_limit: '1' })).toEqual(['upper_limit']);
});
