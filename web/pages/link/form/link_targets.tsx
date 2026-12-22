import { Button, Form, Input, InputNumber, Select, Switch } from 'antd';
import type { Link } from '../link.types';

function MqttFields({ index }: { index: number }) {
    return (
        <div className="grid grid-cols-1 gap-x-3 sm:grid-cols-2">
            <Form.Item
                label="MQTT Client ID"
                name={[index, 'mqtt', 'clientId']}
                className="!mb-3"
                rules={[{ required: true, message: '请输入 Client ID' }]}
            >
                <Input maxLength={128} />
            </Form.Item>
            <Form.Item
                label="保活时间"
                name={[index, 'mqtt', 'keepAliveSeconds']}
                className="!mb-3"
            >
                <InputNumber min={1} max={65535} suffix="秒" className="!w-full" />
            </Form.Item>
            <Form.Item label="用户名" name={[index, 'mqtt', 'username']} className="!mb-3 sm:!mb-0">
                <Input autoComplete="off" />
            </Form.Item>
            <Form.Item
                noStyle
                shouldUpdate={(prev, next) =>
                    prev.targets?.[index]?.mqtt?.hasPassword !==
                    next.targets?.[index]?.mqtt?.hasPassword
                }
            >
                {({ getFieldValue }) => {
                    const hasSavedPassword = Boolean(
                        getFieldValue(['targets', index, 'mqtt', 'hasPassword'])
                    );
                    return (
                        <>
                            <Form.Item
                                label="密码"
                                name={[index, 'mqtt', 'password']}
                                tooltip={hasSavedPassword ? '已保存密码；留空保留原值' : '可选'}
                                className={hasSavedPassword ? '!mb-3 sm:!mb-0' : '!mb-0'}
                            >
                                <Input.Password autoComplete="new-password" />
                            </Form.Item>
                            {hasSavedPassword && (
                                <Form.Item
                                    label="清除已保存密码"
                                    name={[index, 'mqtt', 'clearPassword']}
                                    valuePropName="checked"
                                    className="!mb-0"
                                >
                                    <Switch />
                                </Form.Item>
                            )}
                        </>
                    );
                }}
            </Form.Item>
        </div>
    );
}

export function LinkTargets({
    mqtt,
    newTarget,
}: {
    mqtt: boolean;
    newTarget: (index: number) => Link.Target;
}) {
    return (
        <Form.List
            name="targets"
            rules={[
                {
                    validator: async (_, targets) => {
                        if (!targets?.length) throw new Error('至少配置一个目标地址');
                    },
                },
            ]}
        >
            {(fields, { add, remove }, { errors }) => (
                <div className="mb-4">
                    <div className="mb-2 flex items-center justify-between">
                        <span className="font-medium text-slate-800">目标地址</span>
                        <Button
                            type="dashed"
                            size="small"
                            onClick={() => add(newTarget(fields.length + 1))}
                        >
                            添加目标
                        </Button>
                    </div>
                    {fields.map((field, index) => (
                        <div
                            key={field.key}
                            className="mb-3 rounded-lg border border-slate-200 bg-slate-50/50 p-3"
                        >
                            <Form.Item name={[field.name, 'id']} hidden>
                                <Input />
                            </Form.Item>
                            <div className="mb-2 flex items-center justify-between">
                                <span className="text-xs font-medium text-slate-600">
                                    目标 #{index + 1}
                                </span>
                                <Button
                                    danger
                                    size="small"
                                    type="text"
                                    onClick={() => remove(field.name)}
                                >
                                    删除
                                </Button>
                            </div>
                            <div className="grid grid-cols-1 gap-x-3 sm:grid-cols-2">
                                <Form.Item
                                    label="目标名称"
                                    name={[field.name, 'name']}
                                    className="!mb-3"
                                    rules={[{ required: true, message: '请输入名称' }]}
                                >
                                    <Input placeholder="目标名称" />
                                </Form.Item>
                                <Form.Item
                                    label="状态"
                                    name={[field.name, 'status']}
                                    className="!mb-3"
                                >
                                    <Select
                                        options={[
                                            { value: 'enabled', label: '启用' },
                                            { value: 'disabled', label: '禁用' },
                                        ]}
                                    />
                                </Form.Item>
                                <Form.Item
                                    label={mqtt ? 'Broker 地址' : '目标 IP'}
                                    name={[field.name, 'ip']}
                                    className={mqtt ? '!mb-3' : '!mb-0'}
                                    rules={[
                                        { required: true, message: '请输入目标IP' },
                                        mqtt
                                            ? {}
                                            : {
                                                  pattern: /^(\d{1,3}\.){3}\d{1,3}$/,
                                                  message: 'IPv4格式错误',
                                              },
                                    ]}
                                >
                                    <Input
                                        placeholder={mqtt ? 'Broker 域名或 IP' : '192.168.1.100'}
                                    />
                                </Form.Item>
                                <Form.Item
                                    label="端口"
                                    name={[field.name, 'port']}
                                    className={mqtt ? '!mb-3' : '!mb-0'}
                                    rules={[
                                        { required: true, message: '请输入端口' },
                                        { type: 'number', min: 1, max: 65535, message: '1-65535' },
                                    ]}
                                >
                                    <InputNumber className="!w-full" min={1} max={65535} />
                                </Form.Item>
                            </div>
                            {mqtt && <MqttFields index={field.name} />}
                        </div>
                    ))}
                    <Form.ErrorList errors={errors} />
                </div>
            )}
        </Form.List>
    );
}
