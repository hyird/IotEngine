import { Alert, Form, Input, InputNumber, Switch } from 'antd';
import { FormModal } from '@/components/form_modal';
import type { Sync } from '../sync.types';
import { PointFields } from './point_fields';
import type { useRuleEditor } from './use_rule_editor';

const LIMIT_HELP = '可选；公式结果超出时截断为该值再写入，列表标记“已限幅”。留空表示不限。';
const DEADBAND_HELP = '源值为数值时，与上次同步值的差值超过死区才写入；0 表示任意变化都写入。';

export function SyncRuleModal({ editor }: { editor: ReturnType<typeof useRuleEditor> }) {
    const { form, open, editing, onClose, afterClose, submit, clearPointOfChangedDevice, saving } =
        editor;
    return (
        <FormModal
            open={open}
            title={editing ? '编辑同步规则' : '新增同步规则'}
            onCancel={onClose}
            afterClose={afterClose}
            onOk={() => form.submit()}
            confirmLoading={saving}
            destroyOnHidden
        >
            <Alert
                type="info"
                showIcon
                className="mb-4"
                title="源点位值变化时按公式计算并写入目标点位。写入经设备命令链路下发：目标设备需开启远程控制，操作人需具备目标设备的操作权限和源设备的查看权限。"
            />
            <Form
                form={form}
                layout="vertical"
                onFinish={submit}
                onValuesChange={clearPointOfChangedDevice}
            >
                <Form.Item label="规则名称" name="name" required>
                    <Input maxLength={128} placeholder="请输入规则名称" />
                </Form.Item>
                <PointFields form={form} editing={editing} open={open} />
                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Form.Item label="写入下限" name="lower_limit" tooltip={LIMIT_HELP}>
                        <InputNumber className="w-full" placeholder="不限" />
                    </Form.Item>
                    <Form.Item
                        label="写入上限"
                        name="upper_limit"
                        tooltip={LIMIT_HELP}
                        dependencies={['lower_limit']}
                        rules={[
                            ({ getFieldValue }) => ({
                                validator: async (_, upper?: number | null) => {
                                    const lower = getFieldValue('lower_limit') as number | null;
                                    if (lower != null && upper != null && lower > upper)
                                        throw new Error('写入上限不能小于下限');
                                },
                            }),
                        ]}
                    >
                        <InputNumber className="w-full" placeholder="不限" />
                    </Form.Item>
                    <Form.Item label="死区" name="deadband" tooltip={DEADBAND_HELP}>
                        <InputNumber min={0} className="w-full" />
                    </Form.Item>
                    <Form.Item
                        label="启用"
                        name="status"
                        valuePropName="checked"
                        getValueProps={(status?: Sync.Status) => ({
                            checked: status === 'enabled',
                        })}
                        normalize={(checked: boolean) => (checked ? 'enabled' : 'disabled')}
                    >
                        <Switch />
                    </Form.Item>
                </div>
            </Form>
        </FormModal>
    );
}
