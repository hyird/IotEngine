import { JsonEditor } from '@/components/json_editor';
import { Field } from '@/components/ui/form';
import { Input, NumberInput } from '@/components/ui/input';
import { SectionDivider } from '@/components/ui/panel';
import { Select } from '@/components/ui/select';
import { deviceParameterInputSchema } from '../device.schema';
import type { useDeviceForm } from './use_device_form';

export function ParameterFields({
    parameterDefinitions,
    editing,
    modelId,
    identityProperty,
}: ReturnType<typeof useDeviceForm>['parameters']) {
    return (
        <>
            <SectionDivider className="col-span-full" style={{ margin: '8px 0 12px' }}>
                固有属性
            </SectionDivider>
            {!parameterDefinitions.length && (
                <p className="col-span-full text-sm text-muted">
                    该设备类型尚未定义固有属性，可在协议配置的设备属性中添加。
                </p>
            )}
            {parameterDefinitions.map((parameter) => {
                const value = editing?.parameters?.[parameter.name];
                const initialValue =
                    parameter.dataType === 'JSON'
                        ? value === undefined
                            ? ''
                            : JSON.stringify(value, null, 2)
                        : parameter.dataType === 'BOOL'
                          ? value === true
                              ? 'true'
                              : value === false
                                ? 'false'
                                : undefined
                          : (value ?? undefined);
                return (
                    <Field
                        key={`${modelId}:${parameter.name}:${parameter.dataType}`}
                        name={['parameterInputs', parameter.name]}
                        label={
                            parameter.name === identityProperty
                                ? `${parameter.name}（设备标识符）`
                                : parameter.name
                        }
                        className={parameter.dataType === 'JSON' ? 'col-span-full' : undefined}
                        initialValue={initialValue}
                        preserve={false}
                        rules={[
                            ...(parameter.name === identityProperty
                                ? [
                                      {
                                          required: true,
                                          message: '请输入设备标识符',
                                      },
                                  ]
                                : []),
                            {
                                validator: (_, fieldValue) => {
                                    const parsed = deviceParameterInputSchema(
                                        parameter.dataType
                                    ).safeParse(fieldValue);
                                    return parsed.success
                                        ? Promise.resolve()
                                        : Promise.reject(
                                              new Error(parsed.error.issues[0]?.message)
                                          );
                                },
                            },
                        ]}
                    >
                        {parameter.dataType === 'DOUBLE' ? (
                            <NumberInput className="w-full" placeholder="请输入数值" />
                        ) : parameter.dataType === 'BOOL' ? (
                            <Select
                                allowClear
                                placeholder="请选择"
                                options={[
                                    { value: 'true', label: '是' },
                                    { value: 'false', label: '否' },
                                ]}
                            />
                        ) : parameter.dataType === 'JSON' ? (
                            <JsonEditor label={`${parameter.name}固有属性值`} height="140px" />
                        ) : (
                            <Input placeholder="请输入固有属性值" />
                        )}
                    </Field>
                );
            })}
        </>
    );
}
