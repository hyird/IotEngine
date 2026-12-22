import type { ProtocolConfigMap, ProtocolType } from '../protocol.types';

/** 导出配置项（不含 id/时间戳） */
export type ProtocolExportItem = {
    [P in ProtocolType]: {
        protocol: P;
        name: string;
        enabled: boolean;
        config: ProtocolConfigMap[P];
        remark?: string;
    };
}[ProtocolType];

/** 导入结果 */
export interface ProtocolImportResult {
    total: number;
    success: number;
    renamed: string[];
    failed: {
        name: string;
        reason: string;
    }[];
}
