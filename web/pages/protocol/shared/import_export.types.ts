import type { CreateProtocolConfigDto } from '../protocol.types';

/** 导出配置项（不含 id/时间戳） */
export type ProtocolExportItem = CreateProtocolConfigDto & { enabled: boolean };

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
