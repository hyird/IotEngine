import { expect, test } from 'bun:test';
import { orderPoints } from '../../../web/utils/point_order';

const native = { id: 'native', group: '基础', name: '原生' };
const derived = { id: 'derived', group: '基础', name: '派生' };
const other = { id: 'other', group: '告警', name: '告警' };
const ungrouped = { id: 'ungrouped', name: '未分组' };

test('mixed native and derived order restores derived before native within the same group', () => {
    const ordered = orderPoints([native, derived, other], ['derived', 'native', 'other']);
    expect(ordered.map((point) => point.id)).toEqual(['derived', 'native', 'other']);
    expect(
        orderPoints(
            [native, derived, other],
            ordered.map((point) => point.id)
        )
    ).toEqual(ordered);
});

test('pointOrder is the displayed group flatten order, not hidden cross-group interleaving', () => {
    const ordered = orderPoints(
        [native, derived, other, ungrouped],
        ['derived', 'other', 'native']
    );
    expect(ordered.map((point) => point.id)).toEqual(['derived', 'native', 'other', 'ungrouped']);
    expect(ordered[0]).toBe(derived);
    expect(native.group).toBe('基础');
});

test('new points append in original order, deleted and duplicate order entries are discarded', () => {
    expect(
        orderPoints([native, derived, other], ['deleted', 'derived', 'derived']).map(
            (point) => point.id
        )
    ).toEqual(['derived', 'native', 'other']);
    expect(
        orderPoints([native, other], ['derived', 'native', 'other']).map((point) => point.id)
    ).toEqual(['native', 'other']);
});

test('cross-group moves and ungrouped moves keep the complete mixed order roundtrip', () => {
    const moved = { ...derived, group: '' };
    const points = [native, other, moved, ungrouped];
    expect(
        orderPoints(points, ['native', 'other', 'derived', 'ungrouped']).map((point) => [
            point.id,
            point.group ?? '',
        ])
    ).toEqual([
        ['native', '基础'],
        ['other', '告警'],
        ['derived', ''],
        ['ungrouped', ''],
    ]);
    expect(orderPoints([], ['deleted'])).toEqual([]);
});
