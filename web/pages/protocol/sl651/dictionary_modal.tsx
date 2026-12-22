import { Button, Form, Input, Select } from 'antd';
import { useLayoutEffect, useRef } from 'react';
import { FormModal } from '@/components/form_modal';
import type { ProtocolConfigItem } from '../protocol.types';
import type { DeviceModalProps } from '../shared/device_modal';
import { FormListCards, type FormListRow } from '../shared/form_list_cards';
import { dictionaryFormValues, dictionaryItems } from './dictionary';
import type { SL651Element } from './sl651.types';

interface DictConfigModalProps extends DeviceModalProps {
    typeId?: string;
    funcId?: string;
    element?: SL651Element;
    types: ProtocolConfigItem<'SL651'>[];
}

export function DictConfigModal({
    open,
    typeId,
    funcId,
    element,
    types,
    onCancel,
    afterClose,
    saveMutation,
}: DictConfigModalProps) {
    const [form] = Form.useForm();
    const prevOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen || !element) return;
        form.resetFields();
        form.setFieldsValue(dictionaryFormValues(element));
    }, [element, form, open]);
    const handleOk = async () => {
        if (!typeId || !funcId || !element) return;
        const values = await form.validateFields();
        const type = types.find((t) => t.id === typeId);
        if (!type) return;
        const cleanedItems = dictionaryItems(values);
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
