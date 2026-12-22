import { useState } from 'react';
import { usePermissions } from '@/hooks/use_permission';
import {
    useAllProtocolConfigs,
    useProtocolConfigDelete,
    useProtocolConfigSave,
} from '../protocol.service';
import type { ProtocolConfigItem, ProtocolType, SaveProtocolConfigParams } from '../protocol.types';
import { useProtocolImportExport } from './use_import_export';

const EMPTY_PROTOCOL_ITEMS: never[] = [];

/** 协议配置页共享状态：权限、设备类型列表与选中项、保存删除和导入导出。 */
export function useProtocolConfigShell<P extends ProtocolType>(
    protocol: P
): ProtocolConfigShell<P> {
    const { has } = usePermissions();
    const canQuery = has('iot:protocol:query');
    const canAdd = has('iot:protocol:add');
    const { data, isLoading, error } = useAllProtocolConfigs({ protocol }, canQuery);
    const types: ProtocolConfigItem<P>[] = data ?? EMPTY_PROTOCOL_ITEMS;
    const saveMutation = useProtocolConfigSave();
    const deleteMutation = useProtocolConfigDelete();
    const transfer = useProtocolImportExport(protocol);
    // 用户选中的设备类型；未选中或已删除时默认第一个
    const [selectedTypeId, setSelectedTypeId] = useState<string>();
    const activeType = types.find((item) => item.id === selectedTypeId) ?? types.at(0);
    const deleteActiveType = async () => {
        if (!activeType) return;
        const index = types.indexOf(activeType);
        const nextType = types[index + 1] ?? types[index - 1];
        await deleteMutation.mutateAsync(activeType.id);
        setSelectedTypeId(nextType?.id);
    };
    return {
        canQuery,
        canAdd,
        canEdit: has('iot:protocol:edit'),
        canDelete: has('iot:protocol:delete'),
        canImport: has('iot:protocol:import') && canAdd,
        canExport: has('iot:protocol:export'),
        types,
        loading: isLoading,
        error,
        saveMutation,
        deleting: deleteMutation.isPending,
        transfer,
        activeType,
        selectType: setSelectedTypeId,
        deleteActiveType,
    };
}

export interface ProtocolConfigSave {
    isPending: boolean;
    mutateAsync: (params: SaveProtocolConfigParams) => Promise<void>;
}

export interface ProtocolConfigShell<P extends ProtocolType> {
    canQuery: boolean;
    canAdd: boolean;
    canEdit: boolean;
    canDelete: boolean;
    canImport: boolean;
    canExport: boolean;
    types: ProtocolConfigItem<P>[];
    loading: boolean;
    error: Error | null;
    saveMutation: ProtocolConfigSave;
    deleting: boolean;
    transfer: {
        exportConfigs: () => Promise<void>;
        triggerImport: () => void;
        exporting: boolean;
        importing: boolean;
    };
    activeType: ProtocolConfigItem<P> | undefined;
    selectType: (id: string | undefined) => void;
    deleteActiveType: () => Promise<void>;
}
