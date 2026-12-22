import { Button } from '@heroui/react/button';
import { Input as HeroInput } from '@heroui/react/input';
import { InputGroup } from '@heroui/react/input-group';
import { SearchField } from '@heroui/react/search-field';
import { TextArea as HeroTextArea } from '@heroui/react/textarea';
import { Eye, EyeOff, Search } from 'lucide-react';
import { type ComponentProps, type ReactNode, useMemo, useState } from 'react';
import { twMerge } from 'tailwind-merge';

interface InputProps extends Omit<ComponentProps<'input'>, 'prefix' | 'size' | 'children'> {
    prefix?: ReactNode;
    suffix?: ReactNode;
    size?: 'small' | 'large';
    showCount?: boolean;
    onPressEnter?: () => void;
}

function Count({ value, maxLength }: Pick<InputProps, 'value' | 'maxLength'>) {
    return (
        <span className="whitespace-nowrap text-xs text-muted tabular-nums">
            {String(value ?? '').length}
            {maxLength != null && ` / ${maxLength}`}
        </span>
    );
}

export function Input({
    prefix,
    suffix,
    size,
    className,
    showCount,
    onPressEnter,
    onKeyDown,
    ...props
}: InputProps) {
    const input = {
        ...props,
        value: 'value' in props ? (props.value ?? '') : undefined,
        onKeyDown: onPressEnter
            ? (event) => {
                  onKeyDown?.(event);
                  if (
                      event.key === 'Enter' &&
                      !event.nativeEvent.isComposing &&
                      !event.defaultPrevented
                  ) {
                      event.preventDefault();
                      onPressEnter();
                  }
              }
            : onKeyDown,
    } satisfies ComponentProps<'input'>;
    const sizing =
        size === 'small'
            ? 'h-7 px-2 py-1 sm:text-xs'
            : size === 'large'
              ? 'h-11 sm:text-base'
              : undefined;
    if (!prefix && !suffix && !showCount) {
        return <HeroInput {...input} className={twMerge('min-w-0 w-full', sizing, className)} />;
    }
    return (
        <InputGroup
            className={twMerge('min-w-0 w-full', size === 'small' && 'min-h-7', className)}
            isDisabled={props.disabled}
            isInvalid={props['aria-invalid'] === true || props['aria-invalid'] === 'true'}
        >
            {prefix && <InputGroup.Prefix aria-hidden="true">{prefix}</InputGroup.Prefix>}
            <InputGroup.Input {...input} className={sizing} />
            {(suffix || showCount) && (
                <InputGroup.Suffix className="gap-2 px-2">
                    {showCount && <Count value={input.value} maxLength={input.maxLength} />}
                    {suffix}
                </InputGroup.Suffix>
            )}
        </InputGroup>
    );
}

export function PasswordInput(props: Omit<InputProps, 'type' | 'suffix'>) {
    const [visible, setVisible] = useState(false);
    return (
        <Input
            {...props}
            type={visible ? 'text' : 'password'}
            suffix={
                <Button
                    type="button"
                    variant="ghost"
                    size="sm"
                    isIconOnly
                    aria-label="显示密码"
                    aria-pressed={visible}
                    isDisabled={props.disabled}
                    onPress={() => setVisible((current) => !current)}
                >
                    {visible ? <EyeOff aria-hidden="true" /> : <Eye aria-hidden="true" />}
                </Button>
            }
        />
    );
}

interface SearchInputProps {
    className?: string;
    value?: string;
    placeholder: string;
    allowClear?: boolean;
    enterButton?: boolean;
    onChange: (event: { target: { value: string } }) => void;
    onSearch?: (value: string) => void;
}

export function SearchInput({
    className,
    value,
    placeholder,
    allowClear,
    enterButton,
    onChange,
    onSearch,
}: SearchInputProps) {
    return (
        <div className={twMerge('flex min-w-0 items-center gap-1', className)}>
            <SearchField
                className="min-w-0 flex-1"
                aria-label={placeholder}
                value={value}
                onChange={(next) => onChange({ target: { value: next } })}
                onSubmit={onSearch}
            >
                <SearchField.Group>
                    {!enterButton && <SearchField.SearchIcon />}
                    <SearchField.Input placeholder={placeholder} enterKeyHint="search" />
                    {allowClear && <SearchField.ClearButton aria-label="清空搜索" />}
                </SearchField.Group>
            </SearchField>
            {enterButton && (
                <Button
                    type="button"
                    isIconOnly
                    aria-label="搜索"
                    onPress={() => onSearch?.(value ?? '')}
                >
                    <Search aria-hidden="true" />
                </Button>
            )}
        </div>
    );
}

interface TextAreaProps extends ComponentProps<'textarea'> {
    showCount?: boolean;
    status?: 'error';
    autoSize?: { minRows: number; maxRows: number };
}

export function TextArea({ showCount, status, autoSize, className, ...props }: TextAreaProps) {
    const field = (
        <HeroTextArea
            {...props}
            value={'value' in props ? (props.value ?? '') : undefined}
            aria-invalid={status === 'error' || props['aria-invalid']}
            rows={autoSize?.minRows ?? props.rows}
            className={twMerge('min-w-0 w-full', autoSize && 'field-sizing-content', className)}
            style={
                autoSize
                    ? {
                          ...props.style,
                          minHeight: `calc(${autoSize.minRows}lh + 1rem + 2 * var(--border-width-field))`,
                          maxHeight: `calc(${autoSize.maxRows}lh + 1rem + 2 * var(--border-width-field))`,
                      }
                    : props.style
            }
        />
    );
    if (!showCount) return field;
    return (
        <div className="flex w-full flex-col items-end gap-1">
            {field}
            <Count value={props.value} maxLength={props.maxLength} />
        </div>
    );
}

interface NumberInputProps
    extends Pick<
        InputProps,
        | 'id'
        | 'aria-label'
        | 'aria-labelledby'
        | 'aria-describedby'
        | 'aria-invalid'
        | 'aria-required'
        | 'disabled'
        | 'placeholder'
        | 'className'
        | 'suffix'
        | 'inputMode'
    > {
    value?: number | null;
    onChange?: (value: number | null) => void;
    min?: number;
    max?: number;
    step?: number;
    precision?: number;
}

export function NumberInput({
    value,
    onChange,
    min,
    max,
    step,
    precision,
    ...props
}: NumberInputProps) {
    // Keep partial text while editing, but publish numeric changes to the form immediately.
    const [draft, setDraft] = useState<string | null>(null);
    const formatter = useMemo(() => {
        if (precision == null) return undefined;
        // Number inputs require an ASCII decimal point, even in locales using a comma.
        return new Intl.NumberFormat('en-US', {
            useGrouping: false,
            minimumFractionDigits: precision,
            maximumFractionDigits: precision,
        });
    }, [precision]);
    const formatted = value == null ? '' : (formatter?.format(value) ?? value);
    return (
        <Input
            {...props}
            type="number"
            min={min}
            max={max}
            step={step ?? (precision === 0 ? 1 : 'any')}
            value={draft ?? formatted}
            onChange={({ currentTarget }) => {
                const { value: text, valueAsNumber: number, validity } = currentTarget;
                setDraft(text);
                if (validity.badInput) return;
                if (!text) {
                    onChange?.(null);
                    return;
                }
                const rounded = formatter ? Number(formatter.format(number)) : number;
                const next = Math.max(min ?? -Infinity, Math.min(max ?? Infinity, rounded));
                if (next !== value) onChange?.(next);
            }}
            onBlur={() => setDraft(null)}
            onKeyDown={(event) => {
                if (event.key === 'Enter' && !event.nativeEvent.isComposing) setDraft(null);
            }}
        />
    );
}
