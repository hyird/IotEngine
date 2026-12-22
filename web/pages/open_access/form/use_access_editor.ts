import { useState } from 'react';
import { type FormInstance, useForm } from '@/components/ui/form';

export function useAccessEditor<Item, Values extends object>(
    initialValues: (item: Item | null) => Parameters<FormInstance<Values>['setFieldsValue']>[0]
) {
    const [form] = useForm<Values>();
    const [editing, setEditing] = useState<Item | null>(null);
    const [open, setOpen] = useState(false);
    function show(item: Item | null) {
        setEditing(item);
        form.resetFields();
        form.setFieldsValue(initialValues(item));
        setOpen(true);
    }
    function close() {
        setOpen(false);
    }
    function afterClose() {
        setEditing(null);
        form.resetFields();
    }
    return { form, open, editing, show, close, afterClose };
}
