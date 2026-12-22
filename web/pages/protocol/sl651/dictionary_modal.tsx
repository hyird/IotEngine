import { Button } from '@heroui/react/button';
import { useLayoutEffect, useRef } from 'react';
import { FormModal } from '@/components/form_modal';
import { Field, FieldList, Form, useForm, useWatch } from '@/components/ui/form';
import { Input } from '@/components/ui/input';
import { Select } from '@/components/ui/select';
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
    const [form] = useForm();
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
    const mapType = useWatch('mapType', form);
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
            <Form form={form}>
                <Field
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
                </Field>

                <Field
                    label="映射项"
                    tooltip={
                        mapType === 'BIT'
                            ? '配置二进制位对应的文本（位号范围 0-31，可选择位值为0或1时触发）'
                            : '配置数值对应的文本'
                    }
                >
                    <FieldList name="items">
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
                                                <Field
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
                                                </Field>
                                            ),
                                        },
                                        ...(mapType === 'BIT'
                                            ? [
                                                  {
                                                      label: '触发值',
                                                      render: (field: FormListRow) => (
                                                          <Field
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
                                                          </Field>
                                                      ),
                                                  },
                                              ]
                                            : []),
                                        {
                                            label: '映射文本',
                                            render: (field) => (
                                                <Field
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
                                                </Field>
                                            ),
                                        },
                                        ...(mapType === 'BIT'
                                            ? [
                                                  {
                                                      label: '依赖条件',
                                                      render: (field: FormListRow) => (
                                                          <>
                                                              <Field
                                                                  name={[
                                                                      field.name,
                                                                      'dependsOn',
                                                                      'operator',
                                                                  ]}
                                                                  initialValue="AND"
                                                                  className="!mb-2"
                                                              >
                                                                  <Select
                                                                      aria-label="依赖条件逻辑"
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
                                                              </Field>
                                                              <FieldList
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
                                                                                      <Field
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
                                                                                      </Field>
                                                                                      <Field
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
                                                                                              aria-label="依赖位值"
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
                                                                                      </Field>
                                                                                      <Button
                                                                                          size="sm"
                                                                                          variant="danger-soft"
                                                                                          onPress={() =>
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
                                                                              variant="outline"
                                                                              size="sm"
                                                                              onPress={() =>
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
                                                              </FieldList>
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
                                                    variant="danger-soft"
                                                    onPress={() => remove(field.name)}
                                                >
                                                    删除
                                                </Button>
                                            ),
                                        },
                                    ]}
                                />
                                <Button
                                    variant="outline"
                                    className="border-dashed mt-3"
                                    onPress={() => {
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
                                    fullWidth
                                >
                                    + 添加映射项
                                </Button>
                            </>
                        )}
                    </FieldList>
                </Field>
            </Form>
        </FormModal>
    );
}
