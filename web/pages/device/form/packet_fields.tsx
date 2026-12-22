import { Field } from '@/components/ui/form';
import { Input } from '@/components/ui/input';
import { Select } from '@/components/ui/select';
export const PacketFields = ({
    name,
    label,
}: {
    name: 'heartbeat' | 'registration';
    label: string;
}) => (
    <div className="col-span-full grid grid-cols-1 gap-x-4 sm:grid-cols-[140px_minmax(0,1fr)]">
        <Field label={`${label}模式`} name={[name, 'mode']}>
            <Select
                options={[
                    { value: 'OFF', label: '关闭' },
                    { value: 'HEX', label: 'HEX' },
                    { value: 'ASCII', label: 'ASCII' },
                ]}
            />
        </Field>
        <Field noStyle dependencies={[[name, 'mode']]}>
            {({ getFieldValue }) => {
                const mode = getFieldValue([name, 'mode']);
                if (!mode || mode === 'OFF') return null;
                return (
                    <Field
                        label={`${label}内容`}
                        name={[name, 'content']}
                        rules={[
                            { required: true, message: `请输入${label}内容` },
                            {
                                validator: async (_, value: string) => {
                                    if (
                                        mode === 'HEX' &&
                                        value &&
                                        !/^(?:[0-9a-f]{2})+$/i.test(value.replace(/\s/g, ''))
                                    )
                                        throw new Error(
                                            'HEX 内容必须由完整字节组成，例如 AA BB CC DD'
                                        );
                                },
                            },
                        ]}
                        tooltip={
                            mode === 'HEX'
                                ? '十六进制字符串，空格会自动去除'
                                : 'ASCII 字符串，支持 \\r \\n 转义'
                        }
                    >
                        <Input placeholder={mode === 'HEX' ? 'AA BB CC DD' : 'HELLO\\r\\n'} />
                    </Field>
                );
            }}
        </Field>
    </div>
);
