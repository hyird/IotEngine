import { useLayoutEffect, useMemo, useRef } from 'react';
import { FormModal } from '@/components/form_modal';
import { Field, Form, useForm, useWatch } from '@/components/ui/form';
import { Input, NumberInput } from '@/components/ui/input';
import { SectionDivider } from '@/components/ui/panel';
import { AutoComplete, Select } from '@/components/ui/select';
import { normalizeGroupName } from '@/utils/group_key';
import { createUuid } from '@/utils/uuid';
import type { ProtocolConfigItem } from '../protocol.types';
import { ByteOrderOptions } from '../shared/device_type';
import { PointAccessFields } from '../shared/point_access_fields';
import { useFilterableGroupOptions } from '../shared/point_groups';
import { useDlt645PointCreate } from './dlt645.service';
import type { IndustrialConfig, IndustrialPoint, IndustrialProtocol } from './industrial.types';

interface IndustrialPointModalProps {
    protocol: IndustrialProtocol;
    open: boolean;
    identifierLength: number;
    target?: ProtocolConfigItem<IndustrialProtocol>;
    pointSeed?: IndustrialPoint;
    saving: boolean;
    saveConfig: (
        next: IndustrialConfig,
        item: ProtocolConfigItem<IndustrialProtocol>
    ) => Promise<boolean>;
    onCancel: () => void;
    afterClose: () => void;
}

export function IndustrialPointModal({
    protocol,
    open: pointOpen,
    identifierLength,
    target,
    pointSeed,
    saving,
    saveConfig,
    onCancel,
    afterClose,
}: IndustrialPointModalProps) {
    const editingPoint = pointSeed?.id;
    const pointConfig = target?.config;
    const [pointForm] = useForm<IndustrialPoint & { visible: boolean }>();
    const prevPointOpen = useRef(false);
    const create645Point = useDlt645PointCreate();
    const pointType = useWatch('dataType', pointForm);
    const groupNames = useMemo(
        () => [
            ...new Set(
                (pointConfig?.points ?? [])
                    .map((point) => normalizeGroupName(point.group))
                    .filter(Boolean)
            ),
        ],
        [pointConfig?.points]
    );
    const groupOptions = useFilterableGroupOptions(groupNames);
    useLayoutEffect(() => {
        if (pointOpen && !prevPointOpen.current) {
            pointForm.resetFields();
            pointForm.setFieldsValue(
                pointSeed ??
                    ({
                        ...(protocol === 'DLT645' ? {} : { id: createUuid() }),
                        name: '',
                        dataType: protocol === 'DLT645' ? 'BCD' : 'UINT16',
                        writable: false,
                        ...(protocol === 'DLT645'
                            ? {
                                  identifier:
                                      pointConfig?.connection.version === '1997'
                                          ? '9010'
                                          : '00000000',
                                  length: 4,
                                  digits: 2,
                              }
                            : {
                                  area: 'D',
                                  address: 0,
                                  bit: 0,
                                  byteOrder: protocol === 'MC' ? 'LITTLE_ENDIAN' : 'BIG_ENDIAN',
                                  decimals: -1,
                              }),
                    } as IndustrialPoint)
            );
            pointForm.setFieldValue(
                'visible',
                !pointSeed || pointConfig?.pointVisibility?.[pointSeed.id] !== false
            );
        }
        prevPointOpen.current = pointOpen;
    }, [pointOpen, pointSeed, pointConfig, protocol, pointForm]);
    return (
        <FormModal
            open={pointOpen}
            title={editingPoint ? '编辑点位' : '新增点位'}
            onCancel={onCancel}
            afterClose={() => {
                afterClose();
                pointForm.resetFields();
            }}
            confirmLoading={saving || create645Point.isPending}
            onOk={async () => {
                if (!target) return;
                const targetConfig = target.config;
                const { visible, ...values } = await pointForm.validateFields();
                values.group = normalizeGroupName(values.group) || undefined;
                if (protocol === 'DLT645' && !editingPoint) {
                    const { id: _id, ...point } = values;
                    await create645Point.mutateAsync({
                        id: target.id,
                        point: { ...point, visible },
                    });
                    onCancel();
                    return;
                }
                const point = {
                    ...values,
                    id: editingPoint ?? values.id,
                };
                const points = editingPoint
                    ? targetConfig.points.map((item) => (item.id === editingPoint ? point : item))
                    : [...targetConfig.points, point];
                if (
                    await saveConfig(
                        {
                            ...targetConfig,
                            points,
                            pointVisibility: {
                                ...targetConfig.pointVisibility,
                                [point.id]: visible,
                            },
                        },
                        target
                    )
                ) {
                    onCancel();
                }
            }}
        >
            <Form name={`industrial-point-${protocol}`} form={pointForm}>
                <SectionDivider plain className="!my-4">
                    基础信息
                </SectionDivider>
                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    {protocol !== 'DLT645' && (
                        <Field
                            name="id"
                            label="点位标识"
                            className="sm:col-span-2"
                            rules={[{ required: true, max: 64 }]}
                        >
                            <Input disabled={Boolean(editingPoint)} />
                        </Field>
                    )}
                    <Field
                        name="name"
                        label="名称"
                        rules={[{ required: true, max: protocol === 'DLT645' ? 100 : 128 }]}
                    >
                        <Input />
                    </Field>
                    <Field name="group" label="分组" tooltip="留空归入未分组">
                        <AutoComplete
                            allowClear
                            options={groupOptions.options}
                            placeholder="例如：基础信息、告警、控制"
                            filterOption={false}
                            onOpenChange={groupOptions.onOpenChange}
                            onSearch={groupOptions.onSearch}
                        />
                    </Field>
                    <Field name="unit" label="单位">
                        <Input />
                    </Field>
                </div>
                <SectionDivider plain className="!my-4">
                    地址与数据解析
                </SectionDivider>
                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Field name="dataType" label="数据类型" rules={[{ required: true }]}>
                        <Select
                            onChange={() => pointForm.setFieldValue('bit', 0)}
                            options={(protocol === 'DLT645'
                                ? ['BCD', 'BCD_SIGNED', 'HEX']
                                : [
                                      'BOOL',
                                      'INT16',
                                      'UINT16',
                                      'INT32',
                                      'UINT32',
                                      'FLOAT32',
                                      'INT64',
                                      'UINT64',
                                      'DOUBLE',
                                  ]
                            ).map((value) => ({ value, label: value }))}
                        />
                    </Field>
                    {protocol === 'DLT645' ? (
                        <>
                            <Field
                                name="identifier"
                                label="数据标识 DI（高字节在前）"
                                rules={[{ required: true }]}
                            >
                                <Input maxLength={identifierLength} />
                            </Field>
                            <Field
                                name="length"
                                label="数据长度（字节，不包含 DI）"
                                rules={[{ required: true }]}
                            >
                                <NumberInput
                                    className="w-full"
                                    min={1}
                                    max={pointType === 'HEX' ? 200 : 8}
                                    precision={0}
                                />
                            </Field>
                            <Field name="digits" label="小数位数">
                                <NumberInput className="w-full" min={0} max={8} precision={0} />
                            </Field>
                        </>
                    ) : (
                        <>
                            <Field name="area" label="存储区域" rules={[{ required: true }]}>
                                <Select
                                    options={(protocol === 'MC'
                                        ? [
                                              'D',
                                              'W',
                                              'R',
                                              'ZR',
                                              'M',
                                              'X',
                                              'Y',
                                              'B',
                                              'L',
                                              'F',
                                              'V',
                                              'S',
                                              'TN',
                                              'CN',
                                              'TS',
                                              'CS',
                                          ]
                                        : ['D', 'CIO', 'W', 'H', 'A']
                                    ).map((value) => ({ value, label: value }))}
                                />
                            </Field>
                            <Field
                                name="address"
                                label="地址（十进制）"
                                tooltip={
                                    protocol === 'MC'
                                        ? 'X、Y、B、W 等十六进制地址先换算为十进制，例如 X10 填 16。'
                                        : undefined
                                }
                                rules={[{ required: true }]}
                            >
                                <NumberInput
                                    className="w-full"
                                    min={0}
                                    max={protocol === 'MC' ? 16777215 : 65535}
                                    precision={0}
                                />
                            </Field>
                            {protocol === 'FINS' && pointType === 'BOOL' && (
                                <Field name="bit" label="位号">
                                    <NumberInput
                                        className="w-full"
                                        min={0}
                                        max={15}
                                        precision={0}
                                    />
                                </Field>
                            )}
                            <Field name="byteOrder" label="字节序">
                                <Select options={ByteOrderOptions} />
                            </Field>
                            <Field name="decimals" label="采集值小数位（-1 保留原精度）">
                                <NumberInput className="w-full" min={-1} max={8} precision={0} />
                            </Field>
                        </>
                    )}
                </div>
                <SectionDivider plain className="!my-4">
                    显示与控制
                </SectionDivider>
                <PointAccessFields showWritable />
            </Form>
        </FormModal>
    );
}
