import { Autocomplete } from '@heroui/react/autocomplete';
import { CloseButton } from '@heroui/react/close-button';
import { ComboBox } from '@heroui/react/combo-box';
import { Input } from '@heroui/react/input';
import { ListBox } from '@heroui/react/list-box';
import { SearchField } from '@heroui/react/search-field';
import { Select as HeroSelect } from '@heroui/react/select';
import { Loader } from '@heroui-pro/react/loader';
import { type ReactNode, use, useRef } from 'react';
import { ComboBoxStateContext, type Key, useFilter } from 'react-aria-components';
import { twMerge } from 'tailwind-merge';

interface FieldProps {
    id?: string;
    'aria-label'?: string;
    'aria-labelledby'?: string;
    'aria-describedby'?: string;
    'aria-invalid'?: boolean;
    'aria-required'?: boolean;
    disabled?: boolean;
    onBlur?: () => void;
    placeholder?: string;
    allowClear?: boolean;
}

function fieldProps(props: FieldProps) {
    return {
        id: props.id,
        'aria-label':
            props['aria-label'] ??
            (props['aria-labelledby'] ? undefined : (props.placeholder ?? '请选择')),
        'aria-labelledby': props['aria-labelledby'],
        'aria-describedby': props['aria-describedby'],
        isInvalid: props['aria-invalid'],
        isRequired: props['aria-required'],
        validationBehavior: 'aria' as const,
        isDisabled: props.disabled,
        onBlur: props.onBlur,
        allowsEmptyCollection: true,
    };
}

interface Option<T extends Key> {
    value: T;
    label?: string;
    disabled?: boolean;
}

type Selection<T extends Key> =
    | { mode: 'multiple'; value?: T[]; onChange?: (values: T[]) => void }
    | ({ mode?: undefined; value?: T; onSelect?: (value: T) => void } & (
          | { allowClear: true; onChange?: (value: T | undefined) => void }
          | { allowClear?: false; onChange?: (value: T) => void }
      ));

type SelectProps<T extends Key, O extends Option<T>> = FieldProps &
    Selection<T> & {
        options?: readonly (O & Option<T>)[];
        optionRender?: (option: { label: string; data: O }) => ReactNode;
        showSearch?: boolean;
        loading?: boolean;
        className?: string;
        size?: 'small';
        title?: string;
    };

// React Aria strips whitespace from option IDs. Serial line endings, '' and 0 are distinct values.
function optionId(value: Key) {
    return typeof value === 'number' ? `n${value}` : `s${encodeURIComponent(value)}`;
}

function optionValue<T extends Key>(key: Key) {
    const id = String(key);
    return (id.startsWith('n') ? Number(id.slice(1)) : decodeURIComponent(id.slice(1))) as T;
}

function SearchOptions({ children }: { children: ReactNode }) {
    const { contains } = useFilter({ sensitivity: 'base' });
    return (
        <Autocomplete.Filter filter={contains}>
            <SearchField autoFocus aria-label="搜索选项" variant="secondary" className="m-2 mb-0">
                <SearchField.Group>
                    <SearchField.SearchIcon />
                    <SearchField.Input placeholder="搜索选项" />
                    <SearchField.ClearButton aria-label="清空搜索" />
                </SearchField.Group>
            </SearchField>
            {children}
        </Autocomplete.Filter>
    );
}

function emptyOptions() {
    return <div className="px-3 py-4 text-center text-sm text-muted">暂无匹配选项</div>;
}

export function Select<const T extends Key, O extends Option<T> = Option<T>>(
    props: SelectProps<T, O>
) {
    const { options = [], optionRender, loading, allowClear, placeholder = '请选择' } = props;
    const multiple = props.mode === 'multiple';
    const onSelect = multiple ? undefined : props.onSelect;
    const selected = onSelect ? props.value : undefined;
    const list = (
        <ListBox
            className="max-h-80"
            items={options}
            dependencies={[optionRender, onSelect, selected]}
            renderEmptyState={loading ? () => <Loader label="加载中" /> : emptyOptions}
        >
            {(option) => {
                const label = option.label ?? String(option.value);
                return (
                    <ListBox.Item
                        id={optionId(option.value)}
                        textValue={label}
                        isDisabled={option.disabled}
                        onPress={
                            onSelect && selected === option.value
                                ? () => onSelect(option.value)
                                : undefined
                        }
                    >
                        {optionRender ? optionRender({ label, data: option }) : label}
                        <ListBox.ItemIndicator />
                    </ListBox.Item>
                );
            }}
        </ListBox>
    );
    // Explicit undefined is a controlled empty selection, including one-shot insertion menus.
    const value = !('value' in props)
        ? undefined
        : multiple
          ? (props.value?.map(optionId) ?? [])
          : props.value == null
            ? null
            : optionId(props.value);
    return (
        <HeroSelect
            {...fieldProps(props)}
            className={twMerge('min-w-0 max-w-full', props.className)}
            selectionMode={props.mode ?? 'single'}
            placeholder={placeholder}
            value={value}
            onChange={(key) => {
                if (multiple) {
                    if (Array.isArray(key)) props.onChange?.(key.map(optionValue<T>));
                } else if (key == null || key === '') {
                    if (allowClear) props.onChange?.(undefined);
                } else if (!Array.isArray(key)) {
                    const next = optionValue<T>(key);
                    props.onChange?.(next);
                    onSelect?.(next);
                }
            }}
        >
            <HeroSelect.Trigger
                className={twMerge(
                    'w-full min-w-0 items-center gap-1',
                    props.size === 'small' && 'min-h-7 py-1'
                )}
                render={(button) => (
                    <button
                        {...button}
                        type="button"
                        title={props.title}
                        aria-invalid={props['aria-invalid']}
                        aria-keyshortcuts={allowClear ? 'Backspace Delete' : undefined}
                    />
                )}
            >
                <HeroSelect.Value
                    className={twMerge(
                        'flex min-w-0 items-center gap-2',
                        props.size === 'small' && 'text-xs sm:text-xs'
                    )}
                >
                    {({ selectedText, state }) => {
                        const count = state.selectionManager.selectedKeys.size;
                        const text =
                            selectedText ||
                            (typeof state.value === 'string'
                                ? String(optionValue(state.value))
                                : count
                                  ? `已选择 ${count} 项`
                                  : placeholder);
                        return (
                            <>
                                <span className="truncate">{text}</span>
                                {multiple && selectedText && count > 1 && (
                                    <span className="shrink-0 rounded-full bg-default px-2 text-xs tabular-nums">
                                        {count} 项
                                    </span>
                                )}
                            </>
                        );
                    }}
                </HeroSelect.Value>
                {loading && <Loader size="sm" aria-label="加载中" />}
                {allowClear && <HeroSelect.ClearButton title="清空选择" />}
                <HeroSelect.Indicator />
            </HeroSelect.Trigger>
            <HeroSelect.Popover className="max-w-[calc(100vw-2rem)]">
                {props.showSearch || multiple ? <SearchOptions>{list}</SearchOptions> : list}
            </HeroSelect.Popover>
        </HeroSelect>
    );
}

interface AutoCompleteProps extends FieldProps {
    options: readonly { value: string }[];
    value?: string;
    onChange?: (value: string) => void;
    onSearch?: (input: string) => void;
    onOpenChange?: (open: boolean) => void;
    filterOption?: boolean | ((input: string, option: { value: string }) => boolean);
}

function ClearInput({ onClear }: { onClear: () => void }) {
    const state = use(ComboBoxStateContext);
    if (!state?.inputValue) return null;
    return (
        <CloseButton
            slot={null}
            aria-label="清空输入"
            className="absolute end-7 size-6"
            preventFocusOnPress
            onPress={() => {
                state.setInputValue('');
                onClear();
            }}
        />
    );
}

export function AutoComplete(props: AutoCompleteProps) {
    const { filterOption, options, onSearch } = props;
    const input = useRef<HTMLInputElement>(null);
    const clearable = props.allowClear && !props.disabled;
    return (
        <ComboBox
            {...fieldProps(props)}
            fullWidth
            allowsCustomValue
            inputValue={'value' in props ? (props.value ?? '') : undefined}
            onInputChange={props.onChange}
            onOpenChange={props.onOpenChange}
            items={filterOption === false ? options : undefined}
            defaultFilter={
                typeof filterOption === 'function'
                    ? (value, text) => filterOption(text, { value })
                    : undefined
            }
        >
            <ComboBox.InputGroup>
                <Input
                    ref={input}
                    className={clearable ? 'pe-14' : undefined}
                    placeholder={props.placeholder}
                    onInput={(event) => onSearch?.(event.currentTarget.value)}
                />
                {clearable && (
                    <ClearInput
                        onClear={() => {
                            input.current?.focus();
                            onSearch?.('');
                        }}
                    />
                )}
                <ComboBox.Trigger aria-label="展开选项" />
            </ComboBox.InputGroup>
            <ComboBox.Popover className="max-w-[calc(100vw-2rem)]">
                <ListBox className="max-h-80" items={options} renderEmptyState={emptyOptions}>
                    {({ value }) => (
                        <ListBox.Item id={optionId(value)} textValue={value}>
                            {value}
                            <ListBox.ItemIndicator />
                        </ListBox.Item>
                    )}
                </ListBox>
            </ComboBox.Popover>
        </ComboBox>
    );
}
