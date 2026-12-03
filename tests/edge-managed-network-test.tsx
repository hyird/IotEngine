import { expect, test } from 'bun:test';
import type { ComponentProps } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { ManagedNetworkControls } from '../web/pages/edge_node/managed_network_controls';

type Controls = ComponentProps<typeof ManagedNetworkControls>;
const render = (props: Partial<Controls> = {}) =>
    renderToStaticMarkup(
        <ManagedNetworkControls
            reportedPreference="4g_first"
            manualChanges={false}
            disabled={false}
            onUplinkPreferenceChange={() => undefined}
            {...props}
        />
    );

test('hides the control when the node did not report an uplink preference', () => {
    expect(render({ reportedPreference: undefined })).toBe('');
});

test('keeps reported and pending uplink preferences distinct', () => {
    const draft = render({ uplinkPreference: 'wired_first' });
    expect(draft).toContain('当前上报：4G优先');
    expect(draft).toMatch(/<input(?=[^>]*checked)(?=[^>]*value="wired_first")/);
    expect(draft).toContain('有待下发的上行优先级变更');
});

test('pending manual changes disable uplink selection and explain how to proceed', () => {
    const busy = render({ manualChanges: true });
    expect(busy.match(/<input(?=[^>]*disabled)(?=[^>]*type="radio")/g)).toHaveLength(2);
    expect(busy).toContain('请先保存或撤销手动接口修改');
});
