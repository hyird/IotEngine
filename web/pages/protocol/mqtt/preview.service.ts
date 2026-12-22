import { useMutation } from '@tanstack/react-query';
import * as api from '../protocol.api';

/** MQTT 样例报文解析预览，结果只用于编辑弹窗展示。 */
export function useMqttPayloadPreview() {
    return useMutation({ mutationFn: api.previewMqtt });
}
