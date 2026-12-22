import { Switch } from '@/components/ui/choice';
import { Field } from '@/components/ui/form';
import { NumberInput } from '@/components/ui/input';
import { SectionDivider } from '@/components/ui/panel';
import { Select } from '@/components/ui/select';
import type { DeviceGroup } from '../device.types';

const flatten = (
    items: DeviceGroup.TreeItem[]
): {
    value: string;
    label: string;
}[] =>
    items.flatMap((item) => [
        { value: item.id, label: item.name },
        ...flatten(item.children ?? []),
    ]);

const timezoneOptions = Array.from({ length: 105 }, (_, index) => {
    const minutes = index * 15 - 720;
    const value = `${minutes >= 0 ? '+' : '-'}${String(Math.floor(Math.abs(minutes) / 60)).padStart(2, '0')}:${String(Math.abs(minutes) % 60).padStart(2, '0')}`;
    return { value, label: `UTC${value}` };
});

export function RuntimeFields({ groups }: { groups: DeviceGroup.TreeItem[] }) {
    return (
        <>
            <SectionDivider className="col-span-full" style={{ margin: '8px 0 12px' }}>
                运行设置
            </SectionDivider>
            <Field name="group_id" label="设备分组">
                <Select allowClear options={flatten(groups)} />
            </Field>
            <Field name="status" label="状态">
                <Select
                    options={[
                        { value: 'enabled', label: '启用' },
                        { value: 'disabled', label: '停用' },
                    ]}
                />
            </Field>
            <Field name="online_timeout" label="离线超时">
                <NumberInput className="w-full" min={1} max={86400} suffix="秒" />
            </Field>
            <Field name="timezone" label="设备时区">
                <Select showSearch options={timezoneOptions} />
            </Field>
            <Field name="remote_control" label="允许远控" valuePropName="checked">
                <Switch />
            </Field>
        </>
    );
}
