import { App } from 'antd';
import { useCallback, useLayoutEffect, useRef, useState } from 'react';
import { saveDeviceSchema } from '../device.schema';
import { useDeviceSave } from '../device.service';
import type { Device } from '../device.types';

export function useDeviceEditor(
    canQuery: boolean,
    loadDeviceDetail: (id: string) => Promise<Device.Overview>
) {
    const { message } = App.useApp();
    const formVersion = useRef(0);
    const [form, setForm] = useState<{
        version: number;
        open: boolean;
        editing: Device.Overview | null;
    } | null>(null);
    useLayoutEffect(() => {
        if (!canQuery) setForm(null);
        return () => {
            formVersion.current++;
        };
    }, [canQuery]);
    const saveMutation = useDeviceSave();
    const openCreate = () => {
        setForm({ version: ++formVersion.current, open: true, editing: null });
    };
    const openEdit = useCallback(
        async (device: Device.Overview) => {
            const version = ++formVersion.current;
            try {
                const detail = await loadDeviceDetail(device.id);
                if (version !== formVersion.current) return;
                if (detail.id !== device.id || detail.can_edit === false) {
                    message.error('设备信息或编辑权限已变更，请刷新后重试');
                    return;
                }
                setForm({ version, open: true, editing: { ...device, ...detail } });
            } catch (error) {
                if (version !== formVersion.current) return;
                message.error((error as Error).message || '加载设备配置失败');
            }
        },
        [loadDeviceDetail, message]
    );
    const closeForm = () => {
        if (!form || form.version !== formVersion.current) return;
        formVersion.current++;
        setForm({ ...form, open: false });
    };
    const save = (values: Device.CreateDto) => {
        if (!form?.open || form.version !== formVersion.current) return;
        const parsed = saveDeviceSchema.safeParse(values);
        if (!parsed.success) {
            message.error(parsed.error.issues[0]?.message ?? '固有属性无效');
            return;
        }
        saveMutation.mutate(
            { ...values, parameters: parsed.data.parameters, id: form.editing?.id },
            { onSuccess: closeForm }
        );
    };
    const afterClose = () => setForm((current) => (current === form ? null : current));
    return {
        form,
        openCreate,
        openEdit,
        closeForm,
        afterClose,
        save,
        loading: saveMutation.isPending,
    };
}
