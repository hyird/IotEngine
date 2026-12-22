import { Button, Dropdown } from '@heroui/react';
import { Check, Monitor, Moon, Sun } from 'lucide-react';
import { useLayoutEffect, useState } from 'react';

const preferences = {
    system: { name: '跟随系统', Icon: Monitor },
    light: { name: '浅色', Icon: Sun },
    dark: { name: '深色', Icon: Moon },
};

type Preference = keyof typeof preferences;

export function ThemeMenu() {
    const [preference, setPreference] = useState(
        () => document.documentElement.dataset.preference as Preference
    );
    useLayoutEffect(() => {
        const media = window.matchMedia('(prefers-color-scheme: dark)');
        const root = document.documentElement;
        root.dataset.preference = preference;
        const apply = () => {
            const mode = preference === 'system' ? (media.matches ? 'dark' : 'light') : preference;
            root.dataset.theme = mode;
            root.style.colorScheme = mode;
        };
        apply();
        if (preference !== 'system') return;
        media.addEventListener('change', apply);
        return () => media.removeEventListener('change', apply);
    }, [preference]);
    const { Icon, name } = preferences[preference];
    return (
        <Dropdown>
            <Button isIconOnly variant="ghost" aria-label={`主题：${name}`}>
                <Icon size={18} />
            </Button>
            <Dropdown.Popover placement="bottom end">
                <Dropdown.Menu
                    aria-label="主题"
                    selectionMode="single"
                    selectedKeys={[preference]}
                    disallowEmptySelection
                    onAction={(id) => {
                        const next = id as Preference;
                        setPreference(next);
                        try {
                            localStorage.setItem('iot-theme', next);
                        } catch {
                            /* 禁用存储时仅在当前页面应用。 */
                        }
                    }}
                >
                    {Object.entries(preferences).map(([key, { name, Icon }]) => (
                        <Dropdown.Item
                            key={key}
                            id={key}
                            textValue={name}
                            className="min-w-36 gap-2"
                        >
                            <Icon size={16} /> {name}
                            {preference === key && <Check className="ms-auto" size={16} />}
                        </Dropdown.Item>
                    ))}
                </Dropdown.Menu>
            </Dropdown.Popover>
        </Dropdown>
    );
}
