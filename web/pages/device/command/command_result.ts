import type { Device } from '../device.types';

/** 同一 commands 频道切换批次时，旧快照仍可能在途。每个预期 ID 必须恰好出现一次。 */
export function matchesDeviceCommandBatch(
    commandIds: readonly string[],
    result: Device.CommandStatusesResult
) {
    if (!commandIds.length || result.statuses.length !== commandIds.length) return false;
    const remaining = new Set(commandIds);
    return result.statuses.every(({ command_id }) => remaining.delete(command_id));
}

export function summarizeDeviceCommandResult(result: Device.CommandStatusesResult) {
    const failed = result.statuses.find((state) =>
        ['FAILED', 'REJECTED', 'UNKNOWN', 'READBACK_MISMATCH'].includes(state.status)
    );
    if (failed) {
        const reason = failed.reason?.toLowerCase() ?? '';
        const message =
            failed.status === 'UNKNOWN'
                ? reason.includes('write_ack_missing')
                    ? '未收到写入应答，指令可能已执行；请核对设备状态，勿直接重发'
                    : reason.includes('readback')
                      ? '回读未能确认最终设备状态，请核对设备状态，勿直接重发'
                      : '指令结果未知，请核对设备状态，勿直接重发'
                : failed.status === 'READBACK_MISMATCH'
                  ? '回读值与目标不一致，请核对设备状态'
                  : failed.reason || '设备执行指令失败';
        return { failed: true, message };
    }
    if (
        result.statuses.length > 0 &&
        result.statuses.every((status) => status.reason === 'mqtt_broker_acknowledged')
    ) {
        return {
            failed: false,
            message: '控制消息已送达 Broker；设备执行结果需等待设备回执',
        };
    }
    const actualValues = result.statuses.flatMap((status) => status.actual_values ?? []);
    return {
        failed: false,
        message: actualValues.length
            ? `设备执行成功，回读：${actualValues.map((actual) => `${actual.name || actual.element_id}=${actual.value}${actual.unit || ''}`).join('，')}`
            : '设备执行成功，已收到应答',
    };
}
