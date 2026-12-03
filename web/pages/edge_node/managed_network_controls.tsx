import { Button, Flex, Radio, Tag } from 'antd';
import type { Edge } from './edge_node.types';

const uplinkLabels: Record<Edge.NetworkUplinkPreference, string> = {
    '4g_first': '4G优先',
    wired_first: '有线优先',
};
const uplinkOptions = Object.entries(uplinkLabels).map(([value, label]) => ({ value, label }));

export function SwitchModePreview({ ports }: { ports: string[] }) {
    return (
        <div>
            <p>
                以下有线端口将加入 br-lan：{ports.join('、')}。原独立 WAN 接口及其 IPv6 接口将停用。
            </p>
            <p>
                请先接入提供 DHCP 的上游网络。LAN 改为通过上游 DHCP
                获取地址，客户端使用上游网关；节点关闭本地 DHCPv4、IPv6 RA、DHCPv6 和 NDP。4G
                保持独立，不加入网桥。
            </p>
        </div>
    );
}

export function ManagedNetworkControls({
    capability,
    uplinkPreference,
    switchMode,
    manualChanges,
    disabled,
    onUplinkPreferenceChange,
    onSwitchModeChange,
}: {
    capability: Pick<Edge.Capability, 'networkConfigVersion' | 'managedNetwork'>;
    uplinkPreference?: Edge.NetworkUplinkPreference;
    switchMode: boolean;
    manualChanges: boolean;
    disabled: boolean;
    onUplinkPreferenceChange: (value: Edge.NetworkUplinkPreference) => void;
    onSwitchModeChange: (value: boolean) => void;
}) {
    const managed = capability.networkConfigVersion >= 5 ? capability.managedNetwork : undefined;
    if (!managed) return null;
    const { uplinkPreference: reportedPreference, switchPorts, switchModeActive } = managed;

    return (
        <Flex vertical gap={12} className="mb-4">
            {reportedPreference && (
                <fieldset>
                    <legend>上行优先级（当前上报：{uplinkLabels[reportedPreference]}）</legend>
                    <Radio.Group
                        options={uplinkOptions}
                        value={uplinkPreference ?? reportedPreference}
                        disabled={disabled || manualChanges}
                        onChange={(event) => onUplinkPreferenceChange(event.target.value)}
                    />
                </fieldset>
            )}
            <section aria-label="交换机模式">
                <Flex align="center" gap={8} className="mb-2">
                    <span>交换机模式</span>
                    <Tag color={switchModeActive ? 'success' : 'default'}>
                        {switchModeActive ? '节点上报：已启用' : '节点上报：未启用'}
                    </Tag>
                </Flex>
                {switchPorts.length > 0 && (
                    <>
                        <SwitchModePreview ports={switchPorts} />
                        <Button
                            disabled={disabled || manualChanges}
                            onClick={() => onSwitchModeChange(!switchMode)}
                        >
                            {switchMode ? '移除待下发的交换机模式预设' : '加入交换机模式预设'}
                        </Button>
                    </>
                )}
            </section>
            {manualChanges && (reportedPreference || switchPorts.length > 0) && (
                <p role="status">
                    请先保存或撤销手动接口修改，再调整上行优先级或加入交换机模式预设。
                </p>
            )}
            {(uplinkPreference || switchMode) && (
                <p role="status">
                    有待下发的上行优先级或交换机模式预设。若要手动修改接口，请先保存或撤销这些变更。
                </p>
            )}
        </Flex>
    );
}
