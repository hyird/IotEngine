import { useSyncExternalStore } from 'react';

function breakpoint(width: number) {
    const query =
        typeof window === 'undefined' ? null : window.matchMedia(`(min-width: ${width}rem)`);
    return {
        subscribe(notify: () => void) {
            query?.addEventListener('change', notify);
            return () => query?.removeEventListener('change', notify);
        },
        matches: () => query?.matches ?? false,
    };
}

const breakpoints = { sm: breakpoint(40), md: breakpoint(48) };

/** 仅用于切换交互行为，纯布局断点使用 Tailwind。 */
export function useBreakpoint(name: keyof typeof breakpoints) {
    const { subscribe, matches } = breakpoints[name];
    return useSyncExternalStore(subscribe, matches, () => false);
}
