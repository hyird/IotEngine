import type { DeviceTypeBasicConfig, StoragePolicy } from '../protocol.types';

/** 基础设置表单值：名称、启用、备注写顶层，其余写入 config */
export interface DeviceTypeBasicFormValues extends DeviceTypeBasicConfig {
    name: string;
    enabled: boolean;
    remark?: string;
    storagePolicy: StoragePolicy;
    storageIntervalSeconds: number;
}
