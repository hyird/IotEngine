import { Waypoints } from 'lucide-react';
import { APP_NAME } from '@/config/app';

export function Brand({ compact = false }: { compact?: boolean }) {
    return (
        <div className="flex min-w-0 items-center gap-2.5" title={APP_NAME}>
            <span className="grid size-8 shrink-0 place-items-center rounded-lg bg-accent text-accent-foreground">
                <Waypoints size={21} aria-hidden="true" />
            </span>
            <span className={compact ? 'sr-only' : 'text-balance text-sm font-semibold leading-5'}>
                {APP_NAME}
            </span>
        </div>
    );
}
