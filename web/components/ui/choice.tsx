import { Checkbox as HeroCheckbox } from '@heroui/react/checkbox';
import { CheckboxGroup as HeroCheckboxGroup } from '@heroui/react/checkbox-group';
import { Label } from '@heroui/react/label';
import { Radio } from '@heroui/react/radio';
import { RadioGroup as HeroRadioGroup } from '@heroui/react/radio-group';
import { Spinner } from '@heroui/react/spinner';
import { Switch as HeroSwitch } from '@heroui/react/switch';
import { RadioButtonGroup } from '@heroui-pro/react/radio-button-group';
import type { AriaAttributes, ReactNode } from 'react';

interface ChoiceProps
    extends Pick<AriaAttributes, 'aria-label' | 'aria-labelledby' | 'aria-describedby'> {
    id?: string;
    disabled?: boolean;
    'aria-invalid'?: boolean | 'true' | 'false';
    'aria-required'?: boolean | 'true' | 'false';
}

function fieldProps({
    disabled,
    'aria-invalid': invalid,
    'aria-required': required,
    ...props
}: ChoiceProps) {
    return {
        ...props,
        isDisabled: disabled,
        isInvalid: invalid === true || invalid === 'true',
        isRequired: required === true || required === 'true',
        validationBehavior: 'aria' as const,
    };
}

interface SwitchProps extends ChoiceProps {
    checked?: boolean;
    onChange?: (checked: boolean) => void;
    size?: 'small';
    loading?: boolean;
    checkedChildren?: string;
    unCheckedChildren?: string;
}

export function Switch({
    checked = false,
    onChange,
    size,
    loading,
    checkedChildren,
    unCheckedChildren,
    ...props
}: SwitchProps) {
    const text = checked ? checkedChildren : unCheckedChildren;
    return (
        <HeroSwitch
            {...fieldProps(props)}
            isDisabled={loading || props.disabled}
            isSelected={checked}
            size={size === 'small' ? 'sm' : 'md'}
            onChange={onChange}
        >
            <HeroSwitch.Content>
                <HeroSwitch.Control>
                    <HeroSwitch.Thumb>
                        {loading && <Spinner aria-label="保存中" className="size-full" />}
                    </HeroSwitch.Thumb>
                </HeroSwitch.Control>
                {text && <Label>{text}</Label>}
            </HeroSwitch.Content>
        </HeroSwitch>
    );
}

interface CheckboxProps extends ChoiceProps {
    checked?: boolean;
    indeterminate?: boolean;
    onChange?: (event: { target: { checked: boolean } }) => void;
    children?: ReactNode;
    className?: string;
}

function CheckboxContent({ children }: { children?: ReactNode }) {
    return (
        <HeroCheckbox.Content>
            <HeroCheckbox.Control>
                <HeroCheckbox.Indicator />
            </HeroCheckbox.Control>
            {children && <Label className="text-inherit">{children}</Label>}
        </HeroCheckbox.Content>
    );
}

export function Checkbox({
    checked = false,
    indeterminate,
    onChange,
    children,
    className,
    ...props
}: CheckboxProps) {
    return (
        <HeroCheckbox
            {...fieldProps(props)}
            className={className}
            isSelected={checked}
            isIndeterminate={indeterminate}
            onChange={(next) => onChange?.({ target: { checked: next } })}
        >
            <CheckboxContent>{children}</CheckboxContent>
        </HeroCheckbox>
    );
}

interface Option<T extends string> {
    label: string;
    value: T;
}

interface CheckboxGroupProps extends ChoiceProps {
    options: Option<string>[];
    value?: string[];
    onChange?: (value: string[]) => void;
}

export function CheckboxGroup({ options, value = [], onChange, ...props }: CheckboxGroupProps) {
    return (
        <HeroCheckboxGroup
            {...fieldProps(props)}
            className="flex-row flex-wrap gap-2"
            value={value}
            onChange={onChange}
        >
            {options.map((option) => (
                <HeroCheckbox key={option.value} value={option.value}>
                    <CheckboxContent>{option.label}</CheckboxContent>
                </HeroCheckbox>
            ))}
        </HeroCheckboxGroup>
    );
}

interface SegmentedProps<T extends string> extends ChoiceProps {
    options: Option<T>[];
    value?: T;
    onChange?: (value: T) => void;
}

export function Segmented<T extends string>({
    options,
    value,
    onChange,
    ...props
}: SegmentedProps<T>) {
    return (
        <RadioButtonGroup
            {...fieldProps(props)}
            orientation="horizontal"
            className="w-fit flex-wrap gap-1 rounded-xl bg-default p-1"
            value={value ?? null}
            onChange={(next) => onChange?.(next as T)}
        >
            {options.map((option) => (
                <RadioButtonGroup.Item
                    key={option.value}
                    value={option.value}
                    className="rounded-lg border-0 bg-transparent px-3 py-1 text-sm text-muted data-[selected=true]:bg-surface data-[selected=true]:text-foreground data-[selected=true]:shadow-sm data-[selected=true]:ring-0 data-[focus-visible=true]:outline-2 data-[focus-visible=true]:outline-focus"
                >
                    {option.label}
                </RadioButtonGroup.Item>
            ))}
        </RadioButtonGroup>
    );
}

interface RadioGroupProps<T extends string> extends Omit<SegmentedProps<T>, 'onChange'> {
    name?: string;
    optionType?: 'button';
    onChange?: (event: { target: { value: T } }) => void;
}

export function RadioGroup<T extends string>({
    options,
    value,
    optionType,
    onChange,
    ...props
}: RadioGroupProps<T>) {
    const select = (next: string) => onChange?.({ target: { value: next as T } });
    if (optionType === 'button') {
        return <Segmented {...props} options={options} value={value} onChange={select} />;
    }
    return (
        <HeroRadioGroup
            {...fieldProps(props)}
            orientation="horizontal"
            className="flex-wrap"
            value={value ?? null}
            onChange={select}
        >
            {options.map((option) => (
                <Radio key={option.value} value={option.value}>
                    <Radio.Content>
                        <Radio.Control>
                            <Radio.Indicator />
                        </Radio.Control>
                        <Label>{option.label}</Label>
                    </Radio.Content>
                </Radio>
            ))}
        </HeroRadioGroup>
    );
}
