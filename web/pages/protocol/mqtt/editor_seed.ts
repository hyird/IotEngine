import type { ProtocolConfigItem } from '../protocol.types';
import { DEVICE_TYPE_BASIC_DEFAULTS } from '../shared/device_type.defaults';
import { legacyRequiredPointIds } from './command.schema';
import { compileMqttTemplate } from './compile.schema';
import type { MqttEditorSeed, MqttTemplateDraft } from './editor.types';
import { mqttTemplateDraft } from './migrate.schema';

export function buildMqttEditorSeed(
    item?: ProtocolConfigItem<'MQTT'>,
    initialTab = 'points',
    pointId?: string
): MqttEditorSeed {
    const draft: MqttTemplateDraft = item
        ? mqttTemplateDraft(item.config)
        : {
              topic: '',
              reportTemplate: '{}',
              parameters: [],
              commands: [],
              storagePolicy: DEVICE_TYPE_BASIC_DEFAULTS.storagePolicy,
              timeSource: 'received',
              timeFormat: 'unix_ms',
              qos: 1,
              points: [],
          };
    if (item) draft.points = compileMqttTemplate(draft).points;
    if (!draft.commands) {
        draft.commands =
            draft.commandTopic && draft.commandTemplate
                ? [
                      {
                          id: crypto.randomUUID(),
                          name: '控制消息',
                          topic: draft.commandTopic,
                          template: draft.commandTemplate,
                          requiredPointIds: legacyRequiredPointIds(
                              draft.commandTemplate,
                              draft.points
                          ),
                      },
                  ]
                : [];
        draft.commandTopic = '';
        draft.commandTemplate = '';
    }
    draft.reports ??= [
        {
            id: crypto.randomUUID(),
            name: '上报消息',
            topic: draft.topic,
            reportTemplate: draft.reportTemplate,
            qos: draft.qos,
            timeFormat: draft.timeFormat,
            timeSource: draft.timeSource,
        },
    ];
    return { editing: item, draft, initialTab, pointId };
}
