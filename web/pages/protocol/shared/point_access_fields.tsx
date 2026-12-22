import { Switch } from '@/components/ui/choice';
import { Field } from '@/components/ui/form';

interface PointAccessFieldsProps {
    showWritable?: boolean;
    initialVisible?: boolean;
}

/** 点位表单的“可写”“显示”开关。 */
export function PointAccessFields({
    showWritable = false,
    initialVisible,
}: PointAccessFieldsProps) {
    return (
        <div className={showWritable ? 'grid grid-cols-1 gap-x-4 sm:grid-cols-2' : undefined}>
            {showWritable && (
                <Field
                    name="writable"
                    label="可写"
                    valuePropName="checked"
                    tooltip="开启后该点位可用于写操作下发。"
                >
                    <Switch />
                </Field>
            )}
            <Field
                name="visible"
                label="显示"
                valuePropName="checked"
                initialValue={initialVisible}
                tooltip="关闭后仅隐藏展示，仍继续采集、计算、存储和告警。"
            >
                <Switch />
            </Field>
        </div>
    );
}
