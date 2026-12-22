import { type ChangeEvent, type SyntheticEvent, useRef } from 'react';
import { JsonEditor } from '@/components/json_editor';
import { Input } from '@/components/ui/input';
import { Select } from '@/components/ui/select';
import type { MqttTemplateDraft } from './editor.types';
import type { MqttPoint } from './mqtt.types';
import { formatMqttTemplate } from './template.schema';

export function MqttMessageInput({
    value = '',
    onChange,
    points,
    properties,
    label,
    topic = false,
    report = false,
}: {
    value?: string;
    onChange?: (value: string) => void;
    points: readonly MqttPoint[];
    properties: NonNullable<MqttTemplateDraft['parameters']>;
    label: string;
    topic?: boolean;
    report?: boolean;
}) {
    const selection = useRef<[number, number] | null>(null);
    const options = [
        ...(report && !topic ? [{ label: '数据时间：$time', value: '"$time"' }] : []),
        ...properties
            .filter((property) => property.name.trim())
            .map((property) => ({
                label: `固有属性：${property.name}`,
                value: topic
                    ? `{param:${property.name}}`
                    : JSON.stringify(`$param:${property.name}`),
            })),
        ...(topic && report
            ? []
            : points
                  .filter((point) => point.name.trim())
                  .map((point) => ({
                      label: point.name,
                      value: topic
                          ? `{point:${point.name}}`
                          : JSON.stringify(`$point:${point.name}`),
                  }))),
    ];
    const input = {
        value,
        'aria-label': label,
        spellCheck: false,
        onChange: (event: ChangeEvent<HTMLInputElement | HTMLTextAreaElement>) =>
            onChange?.(event.target.value),
        onSelect: (event: SyntheticEvent<HTMLInputElement | HTMLTextAreaElement>) => {
            const target = event.currentTarget;
            selection.current = [
                target.selectionStart ?? value.length,
                target.selectionEnd ?? value.length,
            ];
        },
    };
    return (
        <div>
            {topic ? (
                <Input {...input} maxLength={1024} />
            ) : (
                <JsonEditor
                    value={value}
                    onChange={onChange}
                    label={label}
                    format={formatMqttTemplate}
                    onSelectionChange={(from, to) => {
                        selection.current = [from, to];
                    }}
                />
            )}
            <Select<string>
                className="mt-2 w-full"
                aria-label={`${label}插入属性`}
                placeholder="在光标处插入用户定义的属性"
                value={undefined}
                options={options}
                onSelect={(token: string) => {
                    const [start, end] = selection.current ?? [value.length, value.length];
                    onChange?.(value.slice(0, start) + token + value.slice(end));
                    selection.current = [start + token.length, start + token.length];
                }}
            />
        </div>
    );
}
