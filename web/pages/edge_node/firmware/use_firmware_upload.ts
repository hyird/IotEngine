import { useState } from 'react';
import type { Edge } from '../edge_node.types';
import { useFirmwareUpgradeMutation } from './firmware.service';

export function useFirmwareUpload() {
    const mutation = useFirmwareUpgradeMutation();
    const [progress, setProgress] = useState<Edge.FirmwareUploadProgress>();
    function reset() {
        mutation.reset();
        setProgress(undefined);
    }
    function upload(id: string, data: Edge.FirmwareUpgradeDto, onSuccess: () => void) {
        setProgress({ loadedBytes: 0, totalBytes: data.file.size, percent: 0 });
        mutation.mutate({ id, data, onProgress: setProgress }, { onSuccess });
    }
    return { upload, reset, progress, isPending: mutation.isPending, isError: mutation.isError };
}
