import { Form as HeroForm } from '@heroui/react/form';
import { Label } from '@heroui/react/label';
import RcForm, {
    FieldContext,
    type InternalNamePath,
    type Meta,
    Field as RcField,
    type FieldProps as RcFieldProps,
    type FormInstance as RcFormInstance,
    type FormProps as RcFormProps,
    type StoreValue,
    useForm as useRcForm,
} from '@rc-component/form';
import {
    type AriaAttributes,
    type CSSProperties,
    cloneElement,
    createContext,
    isValidElement,
    type ReactNode,
    use,
    useId,
    useState,
} from 'react';
import { twMerge } from 'tailwind-merge';
import { HelpTip } from '@/components/help_tip';

export { List as FieldList, useWatch } from '@rc-component/form';

export type FormInstance<Values = StoreValue> = RcFormInstance<Values> & {
    readonly id: string;
    focusField: (name: InternalNamePath) => void;
};

const FormContext = createContext<FormInstance | null>(null);
const DisabledContext = createContext(false);
export const FieldLabelContext = createContext<string | undefined>(undefined);

function fieldId(formId: string, name: InternalNamePath) {
    return `${formId}-${encodeURIComponent(JSON.stringify(name))}`;
}

export function useForm<Values = StoreValue>(form?: FormInstance<Values>) {
    const [store] = useRcForm<Values>(form);
    const id = useId();
    const [instance] = useState<FormInstance<Values>>(
        () =>
            form ?? {
                ...store,
                id,
                focusField(name) {
                    // Mount the new error description before moving focus.
                    requestAnimationFrame(() => {
                        const field = document.getElementById(fieldId(id, name));
                        if (!field) return;
                        const control = field.querySelector<HTMLElement>(
                            'input:not([type=hidden]):enabled, textarea:enabled, select:enabled, button:enabled, [contenteditable=true], [tabindex="0"]'
                        );
                        (control ?? field).focus({ preventScroll: true });
                        field.scrollIntoView({ block: 'nearest' });
                    });
                },
            }
    );
    return [instance] as const;
}

export function useFormInstance<Values = StoreValue>(): FormInstance<Values> {
    const form = use(FormContext);
    if (!form) throw new Error('useFormInstance 必须在 Form 中使用');
    return form;
}

const messages = {
    required: `\${label}不能为空`,
    whitespace: `\${label}不能只包含空格`,
    string: { max: `\${label}不能超过 \${max} 个字符` },
};

type FormProps<Values> = Pick<
    RcFormProps<Values>,
    'initialValues' | 'name' | 'onFinish' | 'onValuesChange' | 'className'
> & {
    form?: FormInstance<Values>;
    disabled?: boolean;
    children: ReactNode;
};

export function Form<Values = StoreValue>({
    form,
    disabled = false,
    children,
    className,
    onFinish,
    ...props
}: FormProps<Values>) {
    const [instance] = useForm(form);
    return (
        <RcForm
            {...props}
            form={instance}
            component={false}
            validateMessages={messages}
            onFinish={disabled ? undefined : onFinish}
            onFinishFailed={({ errorFields, outOfDate }) => {
                if (!outOfDate && errorFields.length) instance.focusField(errorFields[0].name);
            }}
        >
            <HeroForm
                id={instance.id}
                className={className}
                validationBehavior="aria"
                onSubmit={(event) => {
                    event.preventDefault();
                    event.stopPropagation();
                    if (!disabled) instance.submit();
                }}
                onReset={(event) => {
                    event.preventDefault();
                    instance.resetFields();
                }}
            >
                <FormContext value={instance}>
                    <DisabledContext value={disabled}>
                        <fieldset className="contents" disabled={disabled}>
                            {children}
                        </fieldset>
                    </DisabledContext>
                </FormContext>
            </HeroForm>
        </RcForm>
    );
}

export function FieldErrors({ errors }: { errors: string[] }) {
    const form = use(FormContext);
    const { prefixName } = use(FieldContext);
    if (!errors.length) return null;
    return (
        <div
            id={form && prefixName ? fieldId(form.id, prefixName) : undefined}
            className="whitespace-pre-line text-sm text-danger"
            role="alert"
            tabIndex={-1}
        >
            {errors.join('\n')}
        </div>
    );
}

type FieldProps = Pick<
    RcFieldProps,
    | 'name'
    | 'rules'
    | 'initialValue'
    | 'dependencies'
    | 'shouldUpdate'
    | 'validateTrigger'
    | 'valuePropName'
    | 'getValueProps'
    | 'getValueFromEvent'
    | 'normalize'
    | 'preserve'
> & {
    label?: ReactNode;
    required?: boolean;
    tooltip?: ReactNode;
    extra?: ReactNode;
    hidden?: boolean;
    noStyle?: boolean;
    className?: string;
    style?: CSSProperties;
    children: ReactNode | ((form: FormInstance) => ReactNode);
};

interface ControlProps extends AriaAttributes {
    id?: string;
    disabled?: boolean;
    onChange?: (...args: unknown[]) => void;
    onBlur?: (...args: unknown[]) => void;
}

export function Field({
    label,
    required,
    tooltip,
    extra,
    hidden,
    noStyle,
    className,
    style,
    children,
    ...props
}: FieldProps) {
    const form = use(FormContext);
    const disabled = use(DisabledContext);
    const inheritedLabel = use(FieldLabelContext);
    const id = useId();
    if (typeof children === 'function') {
        return <RcField {...props}>{() => form && children(form)}</RcField>;
    }

    const labelText = typeof label === 'string' ? label : inheritedLabel;
    const labelId = label != null ? `${id}-label` : undefined;
    const isRequired =
        required ??
        props.rules?.some(
            (rule) => typeof rule !== 'function' && rule.required && !rule.warningOnly
        );
    const nodes = children;
    const child = isValidElement<ControlProps>(nodes) ? nodes : null;
    const controlId = child?.props.id ?? id;

    function render(control?: ControlProps, meta?: Meta) {
        const invalid = Boolean(meta?.errors.length);
        const errorId = `${id}-error`;
        const extraId = extra != null ? `${id}-extra` : undefined;
        const field = form && meta ? fieldId(form.id, meta.name) : undefined;
        let content = nodes;
        if (child && (control || labelId)) {
            const original = child.props;
            const describedBy = [original['aria-describedby'], extraId, invalid && errorId]
                .filter(Boolean)
                .join(' ');
            const binding: ControlProps = {
                ...control,
                id: controlId,
                disabled: disabled || original.disabled,
                'aria-labelledby': original['aria-labelledby'] ?? labelId,
                'aria-label': original['aria-label'] ?? (labelId ? undefined : inheritedLabel),
                'aria-required': isRequired || original['aria-required'],
                'aria-invalid': invalid || original['aria-invalid'] || false,
                'aria-describedby': describedBy || undefined,
            };
            if (control?.onChange && (original.onChange || (invalid && !props.rules?.length))) {
                binding.onChange = (...args) => {
                    if (invalid && meta && !props.rules?.length) {
                        form?.setFields([{ name: meta.name, errors: [] }]);
                    }
                    control.onChange?.(...args);
                    original.onChange?.(...args);
                };
            }
            if (control?.onBlur && original.onBlur) {
                binding.onBlur = (...args) => {
                    control.onBlur?.(...args);
                    original.onBlur?.(...args);
                };
            }
            content = cloneElement(child, binding);
        }
        if (hidden) return <div hidden>{content}</div>;
        if (noStyle && !invalid) return content;
        return (
            <div className={twMerge('mb-5 min-w-0', className)} style={style}>
                {labelId && (
                    <div className="mb-1.5 flex items-center gap-1">
                        <Label
                            id={labelId}
                            htmlFor={controlId}
                            isRequired={isRequired}
                            isInvalid={invalid}
                            isDisabled={disabled}
                        >
                            {label}
                        </Label>
                        {tooltip && <HelpTip title={tooltip} />}
                    </div>
                )}
                {field ? (
                    <div id={field} tabIndex={-1}>
                        {content}
                        <div aria-live="polite">
                            {invalid && (
                                <div
                                    id={errorId}
                                    className="mt-1 whitespace-pre-line text-sm text-danger"
                                >
                                    {meta?.errors.join('\n')}
                                </div>
                            )}
                        </div>
                    </div>
                ) : (
                    <FieldLabelContext value={labelText}>{content}</FieldLabelContext>
                )}
                {extraId && (
                    <div id={extraId} className="mt-1 text-xs text-muted">
                        {extra}
                    </div>
                )}
            </div>
        );
    }

    if (props.name === undefined) return render();
    return (
        <RcField {...props} messageVariables={{ label: labelText ?? '此项' }}>
            {render}
        </RcField>
    );
}
