import { Flex, Radio } from 'antd';
import type { Edge } from './edge_node.types';

const uplinkLabels: Record<Edge.NetworkUplinkPreference, string> = {
    '4g_first': '4G优先',
    wired_first: '有线优先',
};
const uplinkOptions = Object.entries(uplinkLabels).map(([value, label]) => ({ value, label }));

export function ManagedNetworkControls({
    reportedPreference,
    uplinkPreference,
    manualChanges,
    disabled,
    onUplinkPreferenceChange,
}: {
    reportedPreference?: Edge.NetworkUplinkPreference;
    uplinkPreference?: Edge.NetworkUplinkPreference;
    manualChanges: boolean;
    disabled: boolean;
    onUplinkPreferenceChange: (value: Edge.NetworkUplinkPreference) => void;
}) {
    if (!reportedPreference) return null;

    return (
        <Flex vertical gap={12} className="mb-4">
            <fieldset>
                <legend>上行优先级（当前上报：{uplinkLabels[reportedPreference]}）</legend>
                <Radio.Group
                    name="uplinkPreference"
                    options={uplinkOptions}
                    value={uplinkPreference ?? reportedPreference}
                    disabled={disabled || manualChanges}
                    onChange={(event) => onUplinkPreferenceChange(event.target.value)}
                />
            </fieldset>
            {manualChanges && <p role="status">请先保存或撤销手动接口修改，再调整上行优先级。</p>}
            {uplinkPreference && (
                <p role="status">有待下发的上行优先级变更。若要手动修改接口，请先保存或撤销。</p>
            )}
        </Flex>
    );
}
