import { RadioGroup } from '@/components/ui/choice';
import type { Edge } from '../edge_node.types';

const uplinkLabels: Record<Edge.NetworkUplinkPreference, string> = {
    '4g_first': '4G优先',
    wired_first: '有线优先',
};
const uplinkOptions = (Object.keys(uplinkLabels) as Edge.NetworkUplinkPreference[]).map(
    (value) => ({ value, label: uplinkLabels[value] })
);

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
        <div className="flex flex-col gap-3 mb-4">
            <fieldset>
                <legend>上行优先级（当前上报：{uplinkLabels[reportedPreference]}）</legend>
                <RadioGroup
                    aria-label="上行优先级"
                    name="uplinkPreference"
                    options={uplinkOptions}
                    value={uplinkPreference ?? reportedPreference}
                    disabled={disabled || manualChanges}
                    onChange={(event) => onUplinkPreferenceChange(event.target.value)}
                />
            </fieldset>
            {manualChanges && <p role="status">请先保存或撤销手动接口修改，再调整上行优先级。</p>}
        </div>
    );
}
