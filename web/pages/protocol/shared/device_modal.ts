import type { ProtocolConfigSave } from './use_config_shell';

export interface DeviceModalProps {
    open: boolean;
    onCancel: () => void;
    afterClose: () => void;
    saveMutation: ProtocolConfigSave;
}
