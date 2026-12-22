import { Switch } from '@/components/ui/choice';
import { Field } from '@/components/ui/form';
import { Input, NumberInput, TextArea } from '@/components/ui/input';
import { SectionDivider } from '@/components/ui/panel';
import { Select } from '@/components/ui/select';
import { DEVICE_TYPE_BASIC_LIMITS } from './device_type.defaults';
import type { DeviceTypeBasicCapabilities, StoragePolicy } from './device_type.types';

const STORAGE_POLICY_OPTIONS: {
    value: StoragePolicy;
    label: string;
}[] = [
    { value: 'report', label: '每次上报' },
    { value: 'change', label: '数据变化时' },
];

/** 基础设置中的整数秒输入：统一控件形态、单位后缀与范围。 */
function DeviceTypeSecondsItem({
    field,
    label,
    tooltip,
    className,
}: {
    field: keyof typeof DEVICE_TYPE_BASIC_LIMITS;
    label: string;
    tooltip: string;
    className?: string;
}) {
    const { min, max } = DEVICE_TYPE_BASIC_LIMITS[field];
    return (
        <Field
            name={field}
            label={label}
            tooltip={tooltip}
            className={className}
            rules={[{ required: true, message: `请输入 ${min}–${max} 的整数秒` }]}
        >
            <NumberInput className="w-full" precision={0} min={min} max={max} suffix="秒" />
        </Field>
    );
}

const DEVICE_TYPE_NAME_MAX_LENGTH = 50;

const DEVICE_TYPE_REMARK_MAX_LENGTH = 200;

/**
 * 全部协议设备类型弹窗共用的基础设置。
 * 参数只表达协议能力差异；字段名称、顺序、布局、单位与范围一致，不适用的字段不渲染。
 */
export function DeviceTypeBasicSettings({
    readInterval,
    commandFastRead,
}: DeviceTypeBasicCapabilities) {
    return (
        <>
            <SectionDivider plain className="!my-4">
                基础设置
            </SectionDivider>
            <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                <Field
                    name="name"
                    label="名称"
                    rules={[
                        { required: true, whitespace: true, message: '请输入名称' },
                        { max: DEVICE_TYPE_NAME_MAX_LENGTH },
                    ]}
                >
                    <Input
                        placeholder="例如：温湿度传感器"
                        maxLength={DEVICE_TYPE_NAME_MAX_LENGTH}
                    />
                </Field>
                <Field name="enabled" label="启用" valuePropName="checked">
                    <Switch />
                </Field>
                <Field
                    name="remark"
                    label="备注"
                    className="sm:col-span-2"
                    rules={[{ max: DEVICE_TYPE_REMARK_MAX_LENGTH }]}
                >
                    <TextArea
                        rows={2}
                        maxLength={DEVICE_TYPE_REMARK_MAX_LENGTH}
                        showCount
                        placeholder="选填，说明设备类型的用途"
                    />
                </Field>
                {readInterval && (
                    <DeviceTypeSecondsItem
                        field="readInterval"
                        label="采集间隔"
                        tooltip="平台采集时控制读取频率；边缘采集时控制上报频率"
                        className={commandFastRead ? 'sm:col-span-2' : undefined}
                    />
                )}
                {commandFastRead && (
                    <>
                        <DeviceTypeSecondsItem
                            field="commandFastReadDuration"
                            label="写入后快读时长（0 关闭）"
                            tooltip="写入成功后按快读间隔加速读取的时长，0 关闭"
                        />
                        <DeviceTypeSecondsItem
                            field="commandFastReadInterval"
                            label="快读间隔"
                            tooltip="快读时长内的读取间隔"
                        />
                    </>
                )}
                <Field
                    name="storagePolicy"
                    label="存储策略"
                    tooltip="每次上报：每条上报都写入历史；数据变化时：仅点位值变化时写入历史"
                    rules={[{ required: true, message: '请选择存储策略' }]}
                >
                    <Select options={STORAGE_POLICY_OPTIONS} />
                </Field>
                <DeviceTypeSecondsItem
                    field="storageIntervalSeconds"
                    label="存储间隔（0 不限）"
                    tooltip="历史记录每 N 秒最多保存一条，0 不限；存储策略为“数据变化时”时还要求数据变化"
                />
            </div>
        </>
    );
}
