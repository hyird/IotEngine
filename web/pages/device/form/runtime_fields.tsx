import { Divider, Form, InputNumber, Select, Switch } from 'antd';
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
            <Divider
                className="col-span-full"
                style={{ margin: '8px 0 12px' }}
                titlePlacement="start"
            >
                运行设置
            </Divider>
            <Form.Item name="group_id" label="设备分组">
                <Select allowClear options={flatten(groups)} />
            </Form.Item>
            <Form.Item name="status" label="状态">
                <Select
                    options={[
                        { value: 'enabled', label: '启用' },
                        { value: 'disabled', label: '停用' },
                    ]}
                />
            </Form.Item>
            <Form.Item name="online_timeout" label="离线超时">
                <InputNumber className="w-full" min={1} max={86400} suffix="秒" />
            </Form.Item>
            <Form.Item name="timezone" label="设备时区">
                <Select showSearch options={timezoneOptions} />
            </Form.Item>
            <Form.Item name="remote_control" label="允许远控" valuePropName="checked">
                <Switch />
            </Form.Item>
        </>
    );
}
