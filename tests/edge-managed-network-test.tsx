import { expect, test } from 'bun:test';
import type { ComponentProps } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { ManagedNetworkControls } from '../web/pages/edge_node/managed_network_controls';

type Controls = ComponentProps<typeof ManagedNetworkControls>;
const capability = {
    networkConfigVersion: 5,
    managedNetwork: {
        uplinkPreference: '4g_first',
        switchPorts: ['eth0.1', 'eth0.2'],
        switchModeActive: false,
    },
} satisfies Controls['capability'];

const render = (props: Partial<Controls> = {}) =>
    renderToStaticMarkup(
        <ManagedNetworkControls
            capability={capability}
            switchMode={false}
            manualChanges={false}
            disabled={false}
            onUplinkPreferenceChange={() => undefined}
            onSwitchModeChange={() => undefined}
            {...props}
        />
    );

test('requires both a supported network version and an advertised capability', () => {
    for (const version of [3, 4]) {
        expect(render({ capability: { ...capability, networkConfigVersion: version } })).toBe('');
    }
    expect(render({ capability: { networkConfigVersion: 5 } })).toBe('');
    const unadvertised = render({
        capability: {
            networkConfigVersion: 5,
            managedNetwork: { switchPorts: [], switchModeActive: true },
        },
    });
    expect(unadvertised).toContain('节点上报：已启用');
    expect(unadvertised).not.toContain('type="radio"');
    expect(unadvertised).not.toContain('加入交换机模式预设');
});

test('shows the advertised ports and keeps reported state distinct from selected changes', () => {
    const draft = render({ switchMode: true, uplinkPreference: 'wired_first' });
    expect(draft).toContain('当前上报：4G优先');
    expect(draft).toMatch(/<input(?=[^>]*checked)(?=[^>]*value="wired_first")/);
    expect(draft).toContain('节点上报：未启用');
    expect(draft).toContain('eth0.1、eth0.2');
    expect(draft).toContain('移除待下发的交换机模式预设');
});

test('pending manual changes disable both managed actions and explain how to proceed', () => {
    const busy = render({ manualChanges: true });
    expect(busy.match(/<input(?=[^>]*disabled)(?=[^>]*type="radio")/g)).toHaveLength(2);
    expect(busy).toMatch(/<button[^>]*disabled[^>]*><span>加入交换机模式预设/);
    expect(busy).toContain('请先保存或撤销手动接口修改');
});
