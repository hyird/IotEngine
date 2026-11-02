import { expect, test } from 'bun:test';

import { syncRuleSchema } from '../web/pages/sync/sync.schema';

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
    expect(syncRuleSchema.parse({ ...input, name: '  温度同步  ', source_point_id: ' temperature ' })).toEqual({
        ...input,
        expression: 'x',
        deadband: 0,
        status: 'enabled',
    });
    expect(syncRuleSchema.parse({ ...input, expression: '   ', deadband: null }).expression).toBe('x');
    expect(syncRuleSchema.parse({ ...input, expression: '  x * 2  ' }).expression).toBe('x * 2');
});

test('接受合法规则与支持的公式函数', () => {
    const rule = {
        ...input,
        expression: 'if(x > 1e3 && !(x == 0), round(max(abs(x), 2.5) / 10), sqrt(min(x, 4)) % 3)',
        deadband: 0.5,
        status: 'disabled' as const,
    };
    expect(syncRuleSchema.parse(rule)).toEqual(rule);
    expect(syncRuleSchema.safeParse({ ...input, expression: '1' }).success).toBe(true);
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
    expect(issuePaths({ ...sameDevice, source_point_id: TARGET_POINT })).toEqual(['target_point_id']);
    expect(syncRuleSchema.safeParse({ ...input, source_point_id: TARGET_POINT }).success).toBe(true);
});

test('公式只能引用变量 x 且不超过 512 个字符', () => {
    expect(issuePaths({ ...input, expression: 'x + y' })).toEqual(['expression']);
    expect(issuePaths({ ...input, expression: 'value * 2' })).toEqual(['expression']);
    expect(issuePaths({ ...input, expression: 'constructor(x)' })).toEqual(['expression']);
    expect(issuePaths({ ...input, expression: `${'x+'.repeat(256)}x` })).toEqual(['expression']);
    expect(syncRuleSchema.safeParse({ ...input, expression: `${'x+'.repeat(255)}x` }).success).toBe(true);
    const result = syncRuleSchema.safeParse({ ...input, expression: 'x + y + y' });
    expect(result.success ? '' : result.error.issues[0]?.message).toBe('公式只能引用变量 x，不支持：y');
});
