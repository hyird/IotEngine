import { Button, Dropdown, Input } from '@heroui/react';
import dayjs, { type Dayjs } from 'dayjs';
import { Clock3 } from 'lucide-react';
import type { AriaAttributes } from 'react';

const localFormat = 'YYYY-MM-DDTHH:mm:ss';

interface DateTimeProps extends AriaAttributes {
    id?: string;
    value?: Dayjs | null;
    disabled?: boolean;
    onChange?: (value: Dayjs | null) => void;
}

/** datetime-local 按本地时间编辑，保存时由业务层统一转成 UTC。 */
export function DateTimeInput({ value, disabled, onChange, ...props }: DateTimeProps) {
    return (
        <Input
            {...props}
            type="datetime-local"
            step={1}
            className="w-full"
            disabled={disabled}
            value={value?.format(localFormat) ?? ''}
            onChange={(event) => onChange?.(event.target.value ? dayjs(event.target.value) : null)}
        />
    );
}

type Range = [Dayjs, Dayjs];
export function DateTimeRange({
    value: [start, end],
    presets,
    onChange,
}: {
    value: Range;
    presets: { label: string; value: Range }[];
    onChange: (range: Range) => void;
}) {
    return (
        <div className="flex max-w-full flex-wrap items-center gap-2">
            <Input
                type="datetime-local"
                step={1}
                aria-label="开始时间"
                className="max-w-full"
                value={start.format(localFormat)}
                max={end.format(localFormat)}
                onChange={(event) => {
                    if (event.target.value && event.target.validity.valid)
                        onChange([dayjs(event.target.value), end]);
                }}
            />
            <Input
                type="datetime-local"
                step={1}
                aria-label="结束时间"
                className="max-w-full"
                value={end.format(localFormat)}
                min={start.format(localFormat)}
                onChange={(event) => {
                    if (event.target.value && event.target.validity.valid)
                        onChange([start, dayjs(event.target.value)]);
                }}
            />
            <Dropdown>
                <Button variant="outline" aria-label="快捷时间范围" isIconOnly>
                    <Clock3 size={16} />
                </Button>
                <Dropdown.Popover>
                    <Dropdown.Menu
                        aria-label="快捷时间范围"
                        onAction={(key) => onChange(presets[Number(key)].value)}
                    >
                        {presets.map(({ label }, index) => (
                            <Dropdown.Item key={label} id={index}>
                                {label}
                            </Dropdown.Item>
                        ))}
                    </Dropdown.Menu>
                </Dropdown.Popover>
            </Dropdown>
        </div>
    );
}
