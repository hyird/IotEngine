import type { DerivedPoint } from '@/utils/derived_point';

export const DERIVED_KIND_LABELS: Record<DerivedPoint['kind'], string> = {
    expression: '表达式 / 条件',
    average: '窗口平均值',
    minimum: '窗口最小值',
    maximum: '窗口最大值',
};

export const newDerivedPoint = (): DerivedPoint => ({
    id: crypto.randomUUID(),
    name: '',
    group: undefined,
    kind: 'expression',
    expression: 'x',
    unitMode: 'fixed',
    unit: '',
    valueType: 'number',
    inputs: [{ alias: 'x', pointId: '' }],
    maxAgeSeconds: 300,
    visible: true,
});
