export namespace Sync {
    export type Status = 'enabled' | 'disabled';
    export type SyncStatus = 'IDLE' | 'SUBMITTED' | 'FAILED';
    export type CommandStatus =
        | 'ACCEPTED'
        | 'DISPATCHING'
        | 'AWAITING_RESULT'
        | 'SUCCEEDED'
        | 'REJECTED'
        | 'UNKNOWN'
        | 'READBACK_MISMATCH'
        | 'FAILED';
    export interface RuleItem {
        id: string;
        name: string;
        source_device_id: string;
        source_device_name: string;
        source_point_id: string;
        source_point_name: string;
        target_device_id: string;
        target_device_name: string;
        target_point_id: string;
        target_point_name: string;
        expression: string;
        deadband: number;
        /** 写入下限；缺省表示不限 */
        lower_limit?: number;
        /** 写入上限；缺省表示不限 */
        upper_limit?: number;
        status: Status;
        created_at: string;
        updated_at: string;
        last_source_value: string | null;
        last_target_value: string | null;
        /** UTC ISO 时间 */
        last_observed_at: string | null;
        /** UTC ISO 时间 */
        last_synced_at: string | null;
        sync_status: SyncStatus;
        sync_error: string;
        /** 最近一次写入值是否被上下限截断 */
        clamped: boolean;
        command_id: string | null;
        command_status: CommandStatus | null;
        command_reason: string | null;
    }
    export interface RuleDto {
        name: string;
        source_device_id: string;
        source_point_id: string;
        target_device_id: string;
        target_point_id: string;
        expression: string;
        deadband: number;
        /** null 表示不限（PUT 完整替换时清空） */
        lower_limit: number | null;
        upper_limit: number | null;
        status: Status;
    }
    export type RuleQuery = {
        page: number;
        pageSize: number;
        keyword?: string;
    };
    export interface Point {
        id: string;
        name: string;
        kind: 'native' | 'derived';
        data_type: string;
        unit: string;
        writable: boolean;
    }
}
