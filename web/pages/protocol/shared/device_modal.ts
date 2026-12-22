import type { useProtocolConfigSave } from '../protocol.service';

export interface DeviceModalProps {
    open: boolean;
    onCancel: () => void;
    afterClose: () => void;
    onSuccess?: () => void;
    saveMutation: ReturnType<typeof useProtocolConfigSave>;
}
