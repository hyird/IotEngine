import { useMutationWithMessage } from '@/hooks/use_mutation';
import { reuseFirmware, uploadFirmware } from '../edge_node.api';
import { firmwareUpgradeSchema } from '../edge_node.schema';
import type { Edge } from '../edge_node.types';
import { edgeQueryKeys } from '../edge_node.types';

export async function upgradeFirmware(
    id: string,
    data: Edge.FirmwareUpgradeDto,
    onProgress?: (progress: Edge.FirmwareUploadProgress) => void
): Promise<void> {
    const value = firmwareUpgradeSchema.parse(data);
    const digest = await crypto.subtle.digest('SHA-256', await value.file.arrayBuffer());
    const sha256 = Array.from(new Uint8Array(digest), (byte) =>
        byte.toString(16).padStart(2, '0')
    ).join('');
    const { reused } = await reuseFirmware(id, sha256, value.file.size, value.keepSettings);
    if (reused) {
        onProgress?.({ loadedBytes: value.file.size, totalBytes: value.file.size, percent: 100 });
        return;
    }
    await uploadFirmware(id, value, onProgress);
}

export function useFirmwareUpgradeMutation() {
    return useMutationWithMessage({
        mutationFn: (value: {
            id: string;
            data: Edge.FirmwareUpgradeDto;
            onProgress?: (progress: Edge.FirmwareUploadProgress) => void;
        }) => upgradeFirmware(value.id, value.data, value.onProgress),
        successMessage: '固件已上传，刷写任务已下发给当前节点',
        invalidateKeys: [edgeQueryKeys.all],
    });
}
