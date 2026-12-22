import { useQueryClient } from '@tanstack/react-query';
import { useCallback } from 'react';
import * as api from '../protocol.api';
import { getAllProtocolConfigs, protocolQueryKeys } from '../protocol.service';
import type { CreateProtocolConfigDto, ProtocolType } from '../protocol.types';
import { DEVICE_TYPE_NAME_MAX_LENGTH } from './device_type.defaults';
import type { ProtocolExportItem, ProtocolImportResult } from './import_export.types';

/** 生成不冲突的名称 */
function resolveNameConflict(name: string, existingNames: Set<string>): string {
    if (!existingNames.has(name)) return name;
    let index = 1;
    while (true) {
        const suffix = index === 1 ? ' (导入)' : ` (导入) ${index}`;
        const baseName = name
            .slice(0, Math.max(0, DEVICE_TYPE_NAME_MAX_LENGTH - suffix.length))
            .trimEnd();
        const candidate = `${baseName}${suffix}`;
        if (!existingNames.has(candidate)) return candidate;
        index++;
    }
}

export function useProtocolConfigImport() {
    const queryClient = useQueryClient();
    return useCallback(
        async (items: CreateProtocolConfigDto[]): Promise<ProtocolImportResult> => {
            // 数据库按全协议范围约束名称唯一，必须加载全部协议名称后再处理冲突。
            const existingList = await getAllProtocolConfigs(undefined, { _silent: true });
            const existingNames = new Set(existingList.map((config) => config.name));
            const result: ProtocolImportResult = {
                total: items.length,
                success: 0,
                renamed: [],
                failed: [],
            };
            for (const item of items) {
                const finalName = resolveNameConflict(item.name, existingNames);
                if (finalName !== item.name) {
                    result.renamed.push(`${item.name} → ${finalName}`);
                }
                try {
                    await api.create({ ...item, name: finalName }, { _silent: true });
                    existingNames.add(finalName);
                    result.success++;
                } catch (e) {
                    result.failed.push({
                        name: item.name,
                        reason: e instanceof Error ? e.message : '未知错误',
                    });
                }
            }
            // 刷新缓存
            await queryClient.invalidateQueries({ queryKey: protocolQueryKeys.all });
            return result;
        },
        [queryClient]
    );
}

export async function loadProtocolExportData(
    protocol: ProtocolType
): Promise<ProtocolExportItem[]> {
    const configs = await getAllProtocolConfigs(protocol, { _silent: true });
    return configs.map(({ id: _id, created_at: _c, updated_at: _u, ...rest }) => rest);
}
