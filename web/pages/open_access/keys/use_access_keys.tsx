import dayjs, { type Dayjs } from 'dayjs';
import { useMemo } from 'react';
import { CopyText } from '@/components/ui/copy_text';
import { dialog } from '@/components/ui/dialog';
import { Notice } from '@/components/ui/feedback';
import { validateForm } from '@/utils/validation';
import { useAccessEditor } from '../form/use_access_editor';
import { keySaveSchema } from '../open_access.schema';
import { useOpenDevices, useOpenKeys } from '../open_access.service';
import type { Access } from '../open_access.types';
import { useKeyCreate, useKeyDelete, useKeyRotate, useKeyUpdate } from './keys.service';

const EMPTY_KEYS: Access.KeyItem[] = [];
const EMPTY_DEVICES: Access.DeviceOption[] = [];

interface AccessKeyFormValues {
    name: string;
    status: Access.Status;
    allowRealtime: boolean;
    allowHistory: boolean;
    allowCommand: boolean;
    allowAlert: boolean;
    deviceIds: string[];
    expiresAt?: Dayjs | null;
    remark?: string;
}

export function useAccessKeys(showLogs: boolean) {
    const editor = useAccessEditor<Access.KeyItem, AccessKeyFormValues>((editing) =>
        editing
            ? {
                  name: editing.name,
                  status: editing.status,
                  allowRealtime: editing.scopes.includes('device:realtime'),
                  allowHistory: editing.scopes.includes('device:history'),
                  allowCommand: editing.scopes.includes('device:command'),
                  allowAlert: editing.scopes.includes('alert:read'),
                  deviceIds: editing.deviceIds,
                  expiresAt: editing.expiresAt ? dayjs(editing.expiresAt) : null,
                  remark: editing.remark ?? undefined,
              }
            : {
                  status: 'enabled',
                  allowRealtime: true,
                  allowHistory: true,
                  allowCommand: false,
                  allowAlert: false,
                  deviceIds: [],
                  expiresAt: null,
              }
    );
    const query = useOpenKeys();
    const accessKeys = query.data ?? EMPTY_KEYS;
    const { data: devices = EMPTY_DEVICES, isLoading: devicesLoading } = useOpenDevices({
        enabled: accessKeys.length > 0 || editor.open || showLogs,
    });
    const deviceMap = useMemo(
        () => new Map(devices.map((device) => [device.id, device])),
        [devices]
    );
    const keyCreate = useKeyCreate();
    const keyUpdate = useKeyUpdate();
    const keyRotate = useKeyRotate();
    const keyDelete = useKeyDelete();
    const showSecret = (secret: Access.KeySecret, title: string) => {
        dialog.info({
            title,
            width: 640,
            okText: '我已保存',
            content: (
                <div className="space-y-3">
                    <Notice
                        type="warning"
                        showIcon
                        title="该认证 Key 只会展示这一次"
                        description="请立即复制保存；后续页面只保留前缀，无法再次查看完整明文。"
                    />
                    <div className="rounded-lg bg-surface-secondary p-3">
                        <div className="mb-2 text-sm text-muted">完整认证 Key</div>
                        <CopyText
                            text={secret.accessKey}
                            className="!mb-0 break-all font-mono text-sm"
                        >
                            {secret.accessKey}
                        </CopyText>
                    </div>
                </div>
            ),
        });
    };
    function onFinish(values: AccessKeyFormValues) {
        const scopes: Access.Scope[] = [];
        if (values.allowRealtime) scopes.push('device:realtime');
        if (values.allowHistory) scopes.push('device:history');
        if (values.allowCommand) scopes.push('device:command');
        if (values.allowAlert) scopes.push('alert:read');
        const payload = {
            name: values.name,
            status: values.status,
            scopes,
            deviceIds: values.deviceIds,
            expiresAt: values.expiresAt?.toISOString() ?? null,
            remark: values.remark?.trim() || null,
        };
        const validated = validateForm(editor.form, keySaveSchema, payload);
        if (!validated) return;
        if (editor.editing) {
            keyUpdate.mutate(
                { id: editor.editing.id, data: validated },
                { onSuccess: editor.close }
            );
            return;
        }
        keyCreate.mutate(validated, {
            onSuccess: (secret) => {
                editor.close();
                showSecret(secret, '认证 Key 已创建');
            },
        });
    }
    async function onRotate(id: string) {
        const secret = await keyRotate.mutateAsync(id);
        showSecret(secret, '认证 Key 已轮换');
    }
    return {
        query,
        accessKeys,
        deviceMap,
        devices,
        devicesLoading,
        editor: { ...editor, saving: keyCreate.isPending || keyUpdate.isPending, onFinish },
        onRotate,
        onDelete: keyDelete.mutateAsync,
    };
}
