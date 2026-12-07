import {
    App,
    AutoComplete,
    Button,
    Col,
    Divider,
    Form,
    Input,
    InputNumber,
    Row,
    Select,
    Tag,
} from 'antd';
import { useLayoutEffect, useMemo, useRef } from 'react';
import { FormModal } from '@/components/form_modal';
import { normalizeGroupName } from '@/utils/group_key';
import { createUuid } from '@/utils/uuid';
import {
    buildDeviceTypeBasicConfig,
    getSl651DeviceTypeFormValues,
    type useProtocolConfigSave,
} from '../protocol.service';
import {
    DEVICE_TYPE_BASIC_CAPABILITIES,
    type DeviceTypeCommonConfig,
    type FormCondition,
    type FormMapItem,
    type Protocol,
    type SL651,
} from '../protocol.types';
import { PointAccessFields } from './point_access_fields';
import {
    DeviceTypeBasicSettings,
    EncodeList,
    FormListCards,
    type FormListRow,
    useFilterableGroupOptions,
} from './protocol_config_layout';

export type SaveMutation = ReturnType<typeof useProtocolConfigSave>;

export interface Sl651DeviceTypeModalProps {
    open: boolean;
    mode: 'create' | 'edit';
    current?: Protocol.ItemFor<'SL651'>;
    onCancel: () => void;
    afterClose: () => void;
    onSuccess?: () => void;
    saveMutation: SaveMutation;
}

export function Sl651DeviceTypeModal({
    open,
    mode,
    current,
    onCancel,
    afterClose,
    onSuccess,
    saveMutation,
}: Sl651DeviceTypeModalProps) {
    const [form] = Form.useForm();
    const prevOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen) return;
        form.resetFields();
        form.setFieldsValue(getSl651DeviceTypeFormValues(current));
    }, [current, form, open]);
    const handleOk = async () => {
        const values = await form.validateFields();
        const existingConfig = current?.config ?? { funcs: [] };
        await saveMutation.mutateAsync({
            id: current?.id,
            protocol: 'SL651',
            name: values.name,
            enabled: values.enabled,
            config: {
                ...existingConfig,
                responseMode: values.responseMode,
                ...buildDeviceTypeBasicConfig('SL651', values),
            },
            remark: values.remark,
        });
        onSuccess?.();
        onCancel();
    };
    return (
        <FormModal
            title={mode === 'create' ? '新增设备类型' : '编辑设备类型'}
            open={open}
            onOk={handleOk}
            onCancel={onCancel}
            afterClose={() => {
                form.resetFields();
                afterClose();
            }}
            confirmLoading={saveMutation.isPending}
            forceRender
        >
            <Form form={form} layout="vertical" initialValues={getSl651DeviceTypeFormValues()}>
                <DeviceTypeBasicSettings {...DEVICE_TYPE_BASIC_CAPABILITIES.SL651} />
                <Divider titlePlacement="start" plain className="!my-4">
                    协议参数
                </Divider>
                <Form.Item
                    label="应答模式"
                    name="responseMode"
                    rules={[{ required: true, message: '请选择应答模式' }]}
                >
                    <Select
                        options={[
                            { value: 'M1', label: 'M1 - 发送/无回答' },
                            { value: 'M2', label: 'M2 - 发送/确认' },
                            { value: 'M3', label: 'M3 - 多包发送/确认' },
                            { value: 'M4', label: 'M4 - 查询/响应' },
                        ]}
                    />
                </Form.Item>
            </Form>
        </FormModal>
    );
}

export interface DictConfigModalProps {
    open: boolean;
    typeId?: string;
    funcId?: string;
    element?: SL651.Element;
    types: Protocol.ItemFor<'SL651'>[];
    onCancel: () => void;
    afterClose: () => void;
    onSuccess?: () => void;
    saveMutation: SaveMutation;
}

export function DictConfigModal({
    open,
    typeId,
    funcId,
    element,
    types,
    onCancel,
    afterClose,
    onSuccess,
    saveMutation,
}: DictConfigModalProps) {
    const [form] = Form.useForm();
    const prevOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen || !element) return;
        form.resetFields();
        const mapType = element.dictConfig?.mapType || 'VALUE';
        const items = (element.dictConfig?.items || [])
            .filter((item) => item && typeof item === 'object')
            .map((item) => {
                if (mapType === 'VALUE') {
                    return {
                        key: item.key || '',
                        label: item.label || '',
                    };
                }
                const validConditions = (item.dependsOn?.conditions || [])
                    .filter(
                        (c: FormCondition) =>
                            c &&
                            typeof c === 'object' &&
                            c.bitIndex !== undefined &&
                            c.bitValue !== undefined
                    )
                    .map((c: FormCondition) => ({
                        bitIndex: String(c.bitIndex),
                        bitValue: String(c.bitValue),
                    }));
                return {
                    key: item.key || '',
                    label: item.label || '',
                    value: item.value || '1',
                    dependsOn: {
                        operator: item.dependsOn?.operator || 'AND',
                        conditions: validConditions,
                    },
                };
            });
        form.setFieldsValue({ mapType, items });
    }, [element, form, open]);
    const handleOk = async () => {
        if (!typeId || !funcId || !element) return;
        const values = await form.validateFields();
        const type = types.find((t) => t.id === typeId);
        if (!type) return;
        const cleanedItems = (values.items || [])
            .filter((item: FormMapItem) => {
                const key = String(item.key || '').trim();
                const label = String(item.label || '').trim();
                return key !== '' && label !== '';
            })
            .map((item: FormMapItem) => {
                if (values.mapType === 'VALUE') {
                    return {
                        key: String(item.key || '').trim(),
                        label: String(item.label || '').trim(),
                    };
                }
                const cleanedItem: SL651.DictMapItem = {
                    key: String(item.key || '').trim(),
                    label: String(item.label || '').trim(),
                    value: item.value || '1',
                };
                const validConditions = (item.dependsOn?.conditions || [])
                    .filter(
                        (c: FormCondition) =>
                            c &&
                            typeof c === 'object' &&
                            c.bitIndex !== undefined &&
                            c.bitValue !== undefined &&
                            String(c.bitIndex).trim() !== ''
                    )
                    .map((c: FormCondition) => ({
                        bitIndex: String(c.bitIndex).trim(),
                        bitValue: String(c.bitValue),
                    }));
                if (validConditions.length > 0) {
                    cleanedItem.dependsOn = {
                        operator: item.dependsOn?.operator || 'AND',
                        conditions: validConditions,
                    };
                }
                return cleanedItem;
            });
        const newFuncs = type.config.funcs.map((f) => {
            if (f.id !== funcId) return f;
            const newElements = f.elements.map((e) => {
                if (e.id !== element.id) return e;
                if (cleanedItems.length === 0) {
                    const { dictConfig: _dictConfig, ...rest } = e;
                    return rest;
                }
                return {
                    ...e,
                    dictConfig: {
                        mapType: values.mapType,
                        items: cleanedItems,
                    },
                };
            });
            return { ...f, elements: newElements };
        });
        await saveMutation.mutateAsync({
            id: typeId,
            protocol: 'SL651',
            config: { funcs: newFuncs },
        });
        onSuccess?.();
        onCancel();
    };
    const mapType = Form.useWatch('mapType', form);
    return (
        <FormModal
            open={open}
            title={`字典配置 - ${element?.name}`}
            onCancel={onCancel}
            afterClose={() => {
                form.resetFields();
                afterClose();
            }}
            onOk={handleOk}
            confirmLoading={saveMutation.isPending}
            forceRender
            width={800}
        >
            <Form form={form} layout="vertical">
                <Form.Item
                    label="映射类型"
                    name="mapType"
                    rules={[{ required: true, message: '请选择映射类型' }]}
                >
                    <Select
                        options={[
                            { value: 'VALUE', label: '值映射 - 根据数值映射文本' },
                            { value: 'BIT', label: '位映射 - 根据二进制位映射文本' },
                        ]}
                        onChange={() => {
                            form.setFieldsValue({ items: [] });
                        }}
                    />
                </Form.Item>

                <Form.Item
                    label="映射项"
                    tooltip={
                        mapType === 'BIT'
                            ? '配置二进制位对应的文本（位号范围 0-31，可选择位值为0或1时触发）'
                            : '配置数值对应的文本'
                    }
                >
                    <Form.List name="items">
                        {(fields, { add, remove, move }) => (
                            <>
                                <FormListCards
                                    fields={fields}
                                    move={move}
                                    disabled={saveMutation.isPending}
                                    details={[
                                        {
                                            label: mapType === 'BIT' ? '位号' : '数值',
                                            required: true,
                                            render: (field) => (
                                                <Form.Item
                                                    name={[field.name, 'key']}
                                                    rules={[
                                                        { required: true, message: '请输入值' },
                                                        ...(mapType === 'BIT'
                                                            ? [
                                                                  {
                                                                      pattern:
                                                                          /^([0-9]|[1-2][0-9]|3[0-1])$/,
                                                                      message: '位号范围 0-31',
                                                                  },
                                                              ]
                                                            : []),
                                                    ]}
                                                    className="!mb-0"
                                                >
                                                    <Input />
                                                </Form.Item>
                                            ),
                                        },
                                        ...(mapType === 'BIT'
                                            ? [
                                                  {
                                                      label: '触发值',
                                                      render: (field: FormListRow) => (
                                                          <Form.Item
                                                              name={[field.name, 'value']}
                                                              initialValue="1"
                                                              rules={[{ required: true }]}
                                                              className="!mb-0"
                                                          >
                                                              <Select
                                                                  options={[
                                                                      {
                                                                          value: '1',
                                                                          label: '位=1',
                                                                      },
                                                                      {
                                                                          value: '0',
                                                                          label: '位=0',
                                                                      },
                                                                  ]}
                                                              />
                                                          </Form.Item>
                                                      ),
                                                  },
                                              ]
                                            : []),
                                        {
                                            label: '映射文本',
                                            render: (field) => (
                                                <Form.Item
                                                    name={[field.name, 'label']}
                                                    rules={[
                                                        {
                                                            required: true,
                                                            message: '请输入映射文本',
                                                        },
                                                    ]}
                                                    className="!mb-0"
                                                >
                                                    <Input />
                                                </Form.Item>
                                            ),
                                        },
                                        ...(mapType === 'BIT'
                                            ? [
                                                  {
                                                      label: '依赖条件',
                                                      render: (field: FormListRow) => (
                                                          <>
                                                              <Form.Item
                                                                  name={[
                                                                      field.name,
                                                                      'dependsOn',
                                                                      'operator',
                                                                  ]}
                                                                  initialValue="AND"
                                                                  className="!mb-2"
                                                              >
                                                                  <Select
                                                                      options={[
                                                                          {
                                                                              value: 'AND',
                                                                              label: 'AND（全满足）',
                                                                          },
                                                                          {
                                                                              value: 'OR',
                                                                              label: 'OR（任一满足）',
                                                                          },
                                                                      ]}
                                                                  />
                                                              </Form.Item>
                                                              <Form.List
                                                                  name={[
                                                                      field.name,
                                                                      'dependsOn',
                                                                      'conditions',
                                                                  ]}
                                                              >
                                                                  {(
                                                                      conditions,
                                                                      {
                                                                          add: addCondition,
                                                                          remove: removeCondition,
                                                                      }
                                                                  ) => (
                                                                      <div className="space-y-2">
                                                                          {conditions.map(
                                                                              (condition) => (
                                                                                  <div
                                                                                      key={
                                                                                          condition.key
                                                                                      }
                                                                                      className="grid grid-cols-[minmax(0,1fr)_88px_auto] items-start gap-2"
                                                                                  >
                                                                                      <Form.Item
                                                                                          name={[
                                                                                              condition.name,
                                                                                              'bitIndex',
                                                                                          ]}
                                                                                          className="!mb-0"
                                                                                          rules={[
                                                                                              {
                                                                                                  required: true,
                                                                                                  message:
                                                                                                      '输入位号',
                                                                                              },
                                                                                              {
                                                                                                  pattern:
                                                                                                      /^([0-9]|[1-2][0-9]|3[0-1])$/,
                                                                                                  message:
                                                                                                      '位号 0-31',
                                                                                              },
                                                                                          ]}
                                                                                      >
                                                                                          <Input
                                                                                              size="small"
                                                                                              placeholder="依赖位号 0-31"
                                                                                          />
                                                                                      </Form.Item>
                                                                                      <Form.Item
                                                                                          name={[
                                                                                              condition.name,
                                                                                              'bitValue',
                                                                                          ]}
                                                                                          initialValue="1"
                                                                                          className="!mb-0"
                                                                                          rules={[
                                                                                              {
                                                                                                  required: true,
                                                                                              },
                                                                                          ]}
                                                                                      >
                                                                                          <Select
                                                                                              size="small"
                                                                                              options={[
                                                                                                  {
                                                                                                      value: '1',
                                                                                                      label: '=1',
                                                                                                  },
                                                                                                  {
                                                                                                      value: '0',
                                                                                                      label: '=0',
                                                                                                  },
                                                                                              ]}
                                                                                          />
                                                                                      </Form.Item>
                                                                                      <Button
                                                                                          size="small"
                                                                                          type="text"
                                                                                          danger
                                                                                          onClick={() =>
                                                                                              removeCondition(
                                                                                                  condition.name
                                                                                              )
                                                                                          }
                                                                                      >
                                                                                          删除
                                                                                      </Button>
                                                                                  </div>
                                                                              )
                                                                          )}
                                                                          <Button
                                                                              size="small"
                                                                              onClick={() =>
                                                                                  addCondition({
                                                                                      bitIndex: '',
                                                                                      bitValue: '1',
                                                                                  })
                                                                              }
                                                                          >
                                                                              添加依赖条件
                                                                          </Button>
                                                                      </div>
                                                                  )}
                                                              </Form.List>
                                                          </>
                                                      ),
                                                  },
                                              ]
                                            : []),
                                        {
                                            label: '操作',
                                            action: true,
                                            render: (field) => (
                                                <Button
                                                    type="link"
                                                    danger
                                                    onClick={() => remove(field.name)}
                                                >
                                                    删除
                                                </Button>
                                            ),
                                        },
                                    ]}
                                />
                                <Button
                                    type="dashed"
                                    className="mt-3"
                                    onClick={() => {
                                        if (mapType === 'BIT') {
                                            add({
                                                key: '',
                                                label: '',
                                                value: '1',
                                                dependsOn: { operator: 'AND', conditions: [] },
                                            });
                                        } else {
                                            add({ key: '', label: '' });
                                        }
                                    }}
                                    block
                                >
                                    + 添加映射项
                                </Button>
                            </>
                        )}
                    </Form.List>
                </Form.Item>
            </Form>
        </FormModal>
    );
}

export interface ElementModalProps {
    open: boolean;
    mode: 'create' | 'edit';
    typeId?: string;
    funcId?: string;
    current?: SL651.Element;
    types: Protocol.ItemFor<'SL651'>[];
    onCancel: () => void;
    afterClose: () => void;
    onSuccess?: () => void;
    saveMutation: SaveMutation;
}

export function ElementModal({
    open,
    mode,
    typeId,
    funcId,
    current,
    types,
    onCancel,
    afterClose,
    onSuccess,
    saveMutation,
}: ElementModalProps) {
    const [form] = Form.useForm();
    const positionMode = Form.useWatch('positionMode', form);
    const groupNames = useMemo(() => {
        const type = types.find((t) => t.id === typeId);
        const groups = new Set<string>();
        for (const func of type?.config.funcs || []) {
            for (const element of func.elements || []) {
                const group = normalizeGroupName(element.group);
                if (group) groups.add(group);
            }
            for (const element of func.responseElements || []) {
                const group = normalizeGroupName(element.group);
                if (group) groups.add(group);
            }
        }
        const currentGroup = normalizeGroupName(current?.group);
        if (currentGroup) groups.add(currentGroup);
        return Array.from(groups);
    }, [current?.group, typeId, types]);
    const groupOptions = useFilterableGroupOptions(groupNames);
    const prevOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen || !typeId || !funcId) return;
        form.resetFields();
        form.setFieldsValue(current ?? { encode: 'BCD', length: 1, digits: 0 });
        form.setFieldValue(
            'visible',
            !current ||
                (
                    types.find((item) => item.id === typeId)?.config as
                        | DeviceTypeCommonConfig
                        | undefined
                )?.pointVisibility?.[current.id] !== false
        );
    }, [current, form, funcId, open, typeId, types]);
    const handleOk = async () => {
        if (!typeId || !funcId) return;
        const values = await form.validateFields();
        const type = types.find((t) => t.id === typeId);
        if (!type) return;
        const config = type.config;
        const elementFields = {
            name: values.name,
            group: normalizeGroupName(values.group) || undefined,
            position:
                values.positionMode === 'OFFSET'
                    ? values.position
                    : String(values.position ?? '').replace(/\s/g, ''),
            positionMode: values.positionMode ?? 'GUIDE',
            encode: values.encode,
            length: values.length,
            digits: values.digits,
            unit: values.unit,
            remark: values.remark,
        };
        const pointId = mode === 'create' ? createUuid() : current?.id;
        if (!pointId) return;
        const newFuncs = config.funcs.map((f) => {
            if (f.id !== funcId) return f;
            const newElements: SL651.Element[] =
                mode === 'create'
                    ? [...(f.elements || []), { id: pointId, ...elementFields }]
                    : f.elements.map((e) =>
                          e.id === current?.id ? { ...e, ...elementFields } : e
                      );
            return { ...f, elements: newElements };
        });
        await saveMutation.mutateAsync({
            id: typeId,
            protocol: 'SL651',
            config: {
                funcs: newFuncs,
                pointVisibility: { ...config.pointVisibility, [pointId]: values.visible },
            },
        });
        onSuccess?.();
        onCancel();
    };
    return (
        <FormModal
            open={open}
            title={mode === 'create' ? '新增要素' : '编辑要素'}
            onCancel={onCancel}
            afterClose={() => {
                form.resetFields();
                afterClose();
            }}
            onOk={handleOk}
            confirmLoading={saveMutation.isPending}
            forceRender
        >
            <Form form={form} layout="vertical">
                <Row gutter={12}>
                    <Col xs={24} sm={12}>
                        <Form.Item
                            label="要素名称"
                            name="name"
                            rules={[{ required: true, message: '请输入名称' }]}
                        >
                            <Input />
                        </Form.Item>
                    </Col>
                    <Col xs={24} sm={12}>
                        <Form.Item
                            label="分组"
                            name="group"
                            tooltip="留空归入未分组；拖动到其他分组可换组"
                        >
                            <AutoComplete
                                allowClear
                                options={groupOptions.options}
                                placeholder="例如：基础信息、告警、控制"
                                filterOption={false}
                                onOpenChange={groupOptions.onOpenChange}
                                onSearch={groupOptions.onSearch}
                            />
                        </Form.Item>
                    </Col>
                    <Col xs={24} sm={12}>
                        <Form.Item label="定位方式" name="positionMode" initialValue="GUIDE">
                            <Select
                                options={[
                                    { value: 'GUIDE', label: '按引导符' },
                                    { value: 'OFFSET', label: '固定位置' },
                                ]}
                                onChange={(value) =>
                                    form.setFieldValue('position', value === 'OFFSET' ? 0 : '')
                                }
                            />
                        </Form.Item>
                    </Col>
                    <Col xs={24} sm={12}>
                        <Form.Item
                            label={positionMode === 'OFFSET' ? '正文偏移（字节）' : '引导符（HEX）'}
                            name="position"
                            tooltip={
                                positionMode === 'OFFSET'
                                    ? '从流水号首字节计 0，分包先重组；偏移 8 跳过流水号和发报时间。'
                                    : undefined
                            }
                            rules={[
                                {
                                    required: true,
                                    message:
                                        positionMode === 'OFFSET'
                                            ? '请输入正文偏移'
                                            : '请输入引导符',
                                },
                            ]}
                        >
                            {positionMode === 'OFFSET' ? (
                                <InputNumber
                                    min={0}
                                    max={8388607}
                                    precision={0}
                                    className="!w-full"
                                />
                            ) : (
                                <Input placeholder="例如：3912、FFB028 或 F3F3" />
                            )}
                        </Form.Item>
                    </Col>
                    <Col xs={24} sm={12}>
                        <Form.Item
                            label="编码"
                            name="encode"
                            rules={[{ required: true, message: '请选择编码' }]}
                        >
                            <Select options={EncodeList.map((e) => ({ value: e, label: e }))} />
                        </Form.Item>
                    </Col>
                    <Col xs={24} sm={12}>
                        <Form.Item
                            label="长度（变长要素填 0）"
                            name="length"
                            rules={[{ required: true, message: '请输入长度' }]}
                        >
                            <InputNumber min={0} className="!w-full" />
                        </Form.Item>
                    </Col>
                    <Col xs={24} sm={12}>
                        <Form.Item label="单位" name="unit">
                            <Input placeholder="例如 V、℃、m³/s" />
                        </Form.Item>
                    </Col>
                    <Col xs={24} sm={12}>
                        <Form.Item
                            label="小数位数"
                            name="digits"
                            rules={[{ required: true, message: '请输入小数位数' }]}
                        >
                            <InputNumber min={0} max={7} className="!w-full" />
                        </Form.Item>
                    </Col>
                </Row>
                <PointAccessFields />
                <Form.Item label="备注" name="remark">
                    <Input.TextArea rows={2} />
                </Form.Item>
            </Form>
        </FormModal>
    );
}

export interface FuncModalProps {
    open: boolean;
    mode: 'create' | 'edit';
    typeId?: string;
    current?: SL651.Func;
    types: Protocol.ItemFor<'SL651'>[];
    onCancel: () => void;
    afterClose: () => void;
    onSuccess?: () => void;
    saveMutation: SaveMutation;
}

export function FuncModal({
    open,
    mode,
    typeId,
    current,
    types,
    onCancel,
    afterClose,
    onSuccess,
    saveMutation,
}: FuncModalProps) {
    const { message } = App.useApp();
    const [form] = Form.useForm();
    const prevOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen || !typeId) return;
        form.resetFields();
        form.setFieldsValue(current ?? { dir: 'UP' });
    }, [current, form, open, typeId]);
    const handleOk = async () => {
        if (!typeId) return;
        const values = await form.validateFields();
        const type = types.find((t) => t.id === typeId);
        if (!type) return;
        const config = type.config;
        const duplicate = (config.funcs || []).find(
            (f) => f.funcCode === values.funcCode && (mode === 'create' || f.id !== current?.id)
        );
        if (duplicate) {
            message.error(`功能码 ${values.funcCode} 已存在（${duplicate.name}）`);
            return;
        }
        const newFuncs: SL651.Func[] =
            mode === 'create'
                ? [
                      ...(config.funcs || []),
                      {
                          id: createUuid(),
                          funcCode: values.funcCode,
                          dir: values.dir,
                          name: values.name,
                          remark: values.remark,
                          elements: [],
                      },
                  ]
                : config.funcs.map((f) =>
                      f.id === current?.id
                          ? {
                                ...f,
                                funcCode: values.funcCode,
                                dir: values.dir,
                                name: values.name,
                                remark: values.remark,
                            }
                          : f
                  );
        await saveMutation.mutateAsync({
            id: typeId,
            protocol: 'SL651',
            config: { funcs: newFuncs },
        });
        onSuccess?.();
        onCancel();
    };
    return (
        <FormModal
            title={mode === 'create' ? '新增功能码' : '编辑功能码'}
            open={open}
            onOk={handleOk}
            onCancel={onCancel}
            afterClose={() => {
                form.resetFields();
                afterClose();
            }}
            confirmLoading={saveMutation.isPending}
            forceRender
        >
            <Form form={form} layout="vertical">
                <Form.Item
                    label="名称"
                    name="name"
                    rules={[{ required: true, message: '请输入名称' }]}
                >
                    <Input />
                </Form.Item>
                <Form.Item
                    label="功能码"
                    name="funcCode"
                    rules={[{ required: true, message: '请输入功能码' }]}
                >
                    <Input placeholder="例如 2F" />
                </Form.Item>
                <Form.Item
                    label="方向"
                    name="dir"
                    rules={[{ required: true, message: '请选择方向' }]}
                >
                    <Select
                        options={[
                            { value: 'UP', label: '上行' },
                            { value: 'DOWN', label: '下行' },
                        ]}
                    />
                </Form.Item>
                <Form.Item label="备注" name="remark">
                    <Input.TextArea rows={3} />
                </Form.Item>
            </Form>
        </FormModal>
    );
}

export interface PresetValueModalProps {
    open: boolean;
    typeId?: string;
    funcId?: string;
    element?: SL651.Element;
    types: Protocol.ItemFor<'SL651'>[];
    onCancel: () => void;
    afterClose: () => void;
    onSuccess?: () => void;
    saveMutation: SaveMutation;
}

export function PresetValueModal({
    open,
    typeId,
    funcId,
    element,
    types,
    onCancel,
    afterClose,
    onSuccess,
    saveMutation,
}: PresetValueModalProps) {
    const [form] = Form.useForm();
    const prevOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen || !element) return;
        form.resetFields();
        form.setFieldsValue({ options: element.options || [] });
    }, [element, form, open]);
    const handleOk = async () => {
        if (!typeId || !funcId || !element) return;
        const values = await form.validateFields();
        const type = types.find((t) => t.id === typeId);
        if (!type) return;
        const newFuncs = type.config.funcs.map((f) => {
            if (f.id !== funcId) return f;
            const newElements = f.elements.map((e) =>
                e.id === element.id ? { ...e, options: values.options } : e
            );
            return { ...f, elements: newElements };
        });
        await saveMutation.mutateAsync({
            id: typeId,
            protocol: 'SL651',
            config: { funcs: newFuncs },
        });
        onSuccess?.();
        onCancel();
    };
    return (
        <FormModal
            open={open}
            title={`配置预设值 - ${element?.name}`}
            onCancel={onCancel}
            afterClose={() => {
                form.resetFields();
                afterClose();
            }}
            onOk={handleOk}
            confirmLoading={saveMutation.isPending}
            forceRender
            width={600}
        >
            <Form form={form} layout="vertical">
                <Form.Item label="预设值选项" tooltip="配置后指令下发时可从下拉列表选择">
                    <Form.List name="options">
                        {(fields, { add, remove, move }) => (
                            <>
                                <FormListCards
                                    fields={fields}
                                    move={move}
                                    disabled={saveMutation.isPending}
                                    details={[
                                        {
                                            label: '显示名称',
                                            render: (field) => (
                                                <Form.Item
                                                    name={[field.name, 'label']}
                                                    rules={[
                                                        {
                                                            required: true,
                                                            message: '请输入名称',
                                                        },
                                                    ]}
                                                    className="!mb-0"
                                                >
                                                    <Input />
                                                </Form.Item>
                                            ),
                                        },
                                        {
                                            label: '实际值',
                                            render: (field) => (
                                                <Form.Item
                                                    name={[field.name, 'value']}
                                                    rules={[
                                                        { required: true, message: '请输入值' },
                                                    ]}
                                                    className="!mb-0"
                                                >
                                                    <Input />
                                                </Form.Item>
                                            ),
                                        },
                                        {
                                            label: '操作',
                                            action: true,
                                            render: (field) => (
                                                <Button
                                                    type="link"
                                                    danger
                                                    onClick={() => remove(field.name)}
                                                >
                                                    删除
                                                </Button>
                                            ),
                                        },
                                    ]}
                                />
                                <Button type="dashed" className="mt-3" onClick={() => add()} block>
                                    + 添加预设值
                                </Button>
                            </>
                        )}
                    </Form.List>
                </Form.Item>
            </Form>
        </FormModal>
    );
}

export interface ResponseElementsModalProps {
    open: boolean;
    typeId?: string;
    func?: SL651.Func;
    types: Protocol.ItemFor<'SL651'>[];
    onCancel: () => void;
    afterClose: () => void;
    onSuccess?: () => void;
    saveMutation: SaveMutation;
}

export function ResponseElementsModal({
    open,
    typeId,
    func,
    types,
    onCancel,
    afterClose,
    onSuccess,
    saveMutation,
}: ResponseElementsModalProps) {
    const [form] = Form.useForm();
    const groupNames = useMemo(() => {
        const groups = new Set<string>();
        for (const element of [...(func?.elements || []), ...(func?.responseElements || [])]) {
            const group = normalizeGroupName(element.group);
            if (group) groups.add(group);
        }
        return Array.from(groups);
    }, [func]);
    const groupOptions = useFilterableGroupOptions(groupNames);
    const prevOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen || !func) return;
        form.resetFields();
        form.setFieldsValue({
            responseElements: func.responseElements || [],
        });
    }, [form, func, open]);
    const handleOk = async () => {
        if (!typeId || !func) return;
        const values = await form.validateFields();
        const type = types.find((t) => t.id === typeId);
        if (!type) return;
        const cleanedElements = (values.responseElements || []).map(
            (ele: Partial<SL651.Element>) => ({
                id: ele.id || createUuid(),
                name: ele.name?.trim(),
                group: normalizeGroupName(ele.group) || undefined,
                position:
                    typeof ele.position === 'string'
                        ? ele.position.replace(/\s/g, '')
                        : ele.position,
                positionMode: ele.positionMode ?? 'GUIDE',
                encode: ele.encode,
                length: ele.length,
                digits: Number.isFinite(ele.digits) ? ele.digits : 0,
                unit: ele.unit?.trim() || undefined,
                remark: ele.remark?.trim() || undefined,
            })
        );
        const newFuncs = type.config.funcs.map((f) => {
            if (f.id !== func.id) return f;
            return {
                ...f,
                responseElements: cleanedElements.length > 0 ? cleanedElements : undefined,
            };
        });
        await saveMutation.mutateAsync({
            id: typeId,
            protocol: 'SL651',
            config: { funcs: newFuncs },
        });
        onSuccess?.();
        onCancel();
    };
    return (
        <FormModal
            open={open}
            title={`应答要素配置 - ${func?.name} (${func?.funcCode})`}
            onCancel={onCancel}
            afterClose={() => {
                form.resetFields();
                afterClose();
            }}
            onOk={handleOk}
            confirmLoading={saveMutation.isPending}
            forceRender
            width={900}
        >
            <div className="mb-4">
                <Tag color="blue">下行功能码</Tag>
                <span className="text-slate-500 ml-2">
                    配置设备应答报文的解析要素。设备收到下行指令后会返回应答报文，这里定义如何解析应答报文中的数据。
                </span>
            </div>

            <Form form={form} layout="vertical">
                <Form.List name="responseElements">
                    {(fields, { add, remove, move }) => (
                        <>
                            <FormListCards
                                fields={fields}
                                move={move}
                                disabled={saveMutation.isPending}
                                details={[
                                    {
                                        label: '名称',
                                        render: (field) => (
                                            <Form.Item
                                                name={[field.name, 'name']}
                                                rules={[
                                                    {
                                                        required: true,
                                                        whitespace: true,
                                                        message: '请输入要素名称',
                                                    },
                                                ]}
                                                className="!mb-0"
                                            >
                                                <Input placeholder="要素名称" />
                                            </Form.Item>
                                        ),
                                    },
                                    {
                                        label: '分组',
                                        render: (field) => (
                                            <Form.Item
                                                name={[field.name, 'group']}
                                                className="!mb-0"
                                            >
                                                <AutoComplete
                                                    allowClear
                                                    options={groupOptions.options}
                                                    placeholder="分组"
                                                    filterOption={false}
                                                    onOpenChange={groupOptions.onOpenChange}
                                                    onSearch={groupOptions.onSearch}
                                                />
                                            </Form.Item>
                                        ),
                                    },
                                    {
                                        label: '定位方式',
                                        render: (field) => (
                                            <Form.Item
                                                name={[field.name, 'positionMode']}
                                                initialValue="GUIDE"
                                                className="!mb-0"
                                            >
                                                <Select
                                                    options={[
                                                        { value: 'GUIDE', label: '按引导符' },
                                                        { value: 'OFFSET', label: '固定位置' },
                                                    ]}
                                                    onChange={(value) =>
                                                        form.setFieldValue(
                                                            [
                                                                'responseElements',
                                                                field.name,
                                                                'position',
                                                            ],
                                                            value === 'OFFSET' ? 0 : ''
                                                        )
                                                    }
                                                />
                                            </Form.Item>
                                        ),
                                    },
                                    {
                                        label: '引导符 / 正文偏移',
                                        render: (field) => (
                                            <Form.Item noStyle shouldUpdate>
                                                {() => (
                                                    <Form.Item
                                                        name={[field.name, 'position']}
                                                        className="!mb-0"
                                                        rules={[
                                                            { required: true, message: '必填' },
                                                        ]}
                                                    >
                                                        {form.getFieldValue([
                                                            'responseElements',
                                                            field.name,
                                                            'positionMode',
                                                        ]) === 'OFFSET' ? (
                                                            <InputNumber
                                                                min={0}
                                                                max={8388607}
                                                                precision={0}
                                                                className="!w-full"
                                                            />
                                                        ) : (
                                                            <Input placeholder="例如 3912" />
                                                        )}
                                                    </Form.Item>
                                                )}
                                            </Form.Item>
                                        ),
                                    },
                                    {
                                        label: '编码',
                                        render: (field) => (
                                            <Form.Item
                                                name={[field.name, 'encode']}
                                                rules={[{ required: true, message: '必填' }]}
                                                className="!mb-0"
                                            >
                                                <Select
                                                    options={EncodeList.map((value) => ({
                                                        value,
                                                        label: value,
                                                    }))}
                                                />
                                            </Form.Item>
                                        ),
                                    },
                                    {
                                        label: '字节数',
                                        render: (field) => (
                                            <Form.Item
                                                name={[field.name, 'length']}
                                                rules={[{ required: true, message: '必填' }]}
                                                className="!mb-0"
                                            >
                                                <InputNumber min={1} className="!w-full" />
                                            </Form.Item>
                                        ),
                                    },
                                    {
                                        label: '单位',
                                        render: (field) => (
                                            <Form.Item
                                                name={[field.name, 'unit']}
                                                className="!mb-0"
                                            >
                                                <Input />
                                            </Form.Item>
                                        ),
                                    },
                                    {
                                        label: '小数位数',
                                        render: (field) => (
                                            <Form.Item
                                                name={[field.name, 'digits']}
                                                className="!mb-0"
                                            >
                                                <InputNumber min={0} max={7} className="!w-full" />
                                            </Form.Item>
                                        ),
                                    },
                                    {
                                        label: '备注',
                                        render: (field) => (
                                            <Form.Item
                                                name={[field.name, 'remark']}
                                                className="!mb-0"
                                            >
                                                <Input />
                                            </Form.Item>
                                        ),
                                    },
                                    {
                                        label: '操作',
                                        action: true,
                                        render: (field) => (
                                            <Button
                                                type="link"
                                                danger
                                                onClick={() => remove(field.name)}
                                            >
                                                删除
                                            </Button>
                                        ),
                                    },
                                ]}
                            />
                            <Button
                                type="dashed"
                                onClick={() =>
                                    add({
                                        id: createUuid(),
                                        name: '',
                                        group: undefined,
                                        position: '',
                                        encode: 'BCD',
                                        length: 1,
                                        digits: 0,
                                    })
                                }
                                block
                                className="mt-3"
                            >
                                + 添加应答要素
                            </Button>
                        </>
                    )}
                </Form.List>
            </Form>
        </FormModal>
    );
}
