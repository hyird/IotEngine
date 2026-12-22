import type { Access } from '../open_access.types';

export const STATUS_OPTIONS: Array<{
    label: string;
    value: Access.Status;
}> = [
    { label: '启用', value: 'enabled' },
    { label: '禁用', value: 'disabled' },
];
