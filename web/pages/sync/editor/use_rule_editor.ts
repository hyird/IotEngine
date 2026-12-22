import { useState } from 'react';
import { useForm } from '@/components/ui/form';
import { validateForm } from '@/utils/validation';
import { toRuleDto } from '../rules/rule_payload';
import { syncRuleSchema } from '../sync.schema';
import { useSyncRuleSave } from '../sync.service';
import type { Sync } from '../sync.types';

const DEFAULT_RULE_VALUES: Partial<Sync.RuleDto> = {
    expression: 'x',
    deadband: 0,
    lower_limit: null,
    upper_limit: null,
    status: 'enabled',
};

type RuleFormValues = Partial<Sync.RuleDto>;

export function useRuleEditor() {
    const [editing, setEditing] = useState<Sync.RuleItem | null>(null);
    const [open, setOpen] = useState(false);
    const [form] = useForm<RuleFormValues>();
    const save = useSyncRuleSave();
    function show(rule: Sync.RuleItem | null) {
        setEditing(rule);
        form.resetFields();
        form.setFieldsValue(rule ? toRuleDto(rule) : DEFAULT_RULE_VALUES);
        setOpen(true);
    }
    function onClose() {
        setOpen(false);
    }
    function afterClose() {
        setEditing(null);
        form.resetFields();
    }
    const clearPointOfChangedDevice = (changed: RuleFormValues) => {
        if ('source_device_id' in changed) form.setFieldValue('source_point_id', undefined);
        if ('target_device_id' in changed) form.setFieldValue('target_point_id', undefined);
    };
    const submit = (values: RuleFormValues) => {
        const validated = validateForm(form, syncRuleSchema, values);
        if (!validated) return;
        save.mutate(editing ? { ...validated, id: editing.id } : validated, {
            onSuccess: onClose,
        });
    };
    return {
        form,
        editing,
        open,
        show,
        onClose,
        afterClose,
        submit,
        clearPointOfChangedDevice,
        saving: save.isPending,
    };
}
