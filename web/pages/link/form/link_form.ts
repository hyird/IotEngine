import type { Link } from '../link.types';

type LinkTargetForm = Omit<Link.Target, 'mqtt'> & {
    mqtt?: NonNullable<Link.Target['mqtt']> & { clearPassword?: boolean };
};
export type LinkFormValues = Omit<Link.SaveDto, 'endpoint'> &
    Omit<Link.Endpoint, 'targets'> & {
        id?: string;
        targets: LinkTargetForm[];
    };

export function linkFormValues(record: Link.Item): LinkFormValues {
    return {
        ...record.endpoint,
        execution: 'collector',
        id: record.id,
        name: record.name,
        mode: record.endpoint.mode || 'TCP Client',
        protocol: record.protocol,
        targets: record.endpoint.targets.map((target) => ({
            ...target,
            mqtt: target.mqtt ? { ...target.mqtt, password: '', clearPassword: false } : undefined,
        })),
        status: record.status,
    };
}

function saveTarget(target: LinkTargetForm): Link.Target {
    if (!target.mqtt) return target;
    const { clearPassword, hasPassword: _hasPassword, password, ...mqtt } = target.mqtt;
    // Only an explicit clear sends null. An omitted password keeps the stored credential.
    return { ...target, mqtt: { ...mqtt, password: clearPassword ? null : password || undefined } };
}

export function linkSavePayload(values: LinkFormValues): Link.SaveDto {
    const server = values.mode === 'TCP Server';
    return {
        execution: 'collector',
        name: values.name,
        protocol: values.protocol,
        status: values.status,
        endpoint: {
            transport: 'tcp',
            mode: values.mode,
            ip: server ? '0.0.0.0' : '',
            port: server ? values.port : 0,
            targets: values.mode === 'TCP Client' ? (values.targets ?? []).map(saveTarget) : [],
        },
    };
}
