import { Dialog, type DialogProps } from '@/components/ui/dialog';

/** 内容区上下内边距；吸顶内容据此覆盖滚动区顶部留白。 */
export const FORM_MODAL_BODY_PADDING_BLOCK = 20;

export function resolveFormModalStyles(styles: DialogProps['styles']) {
    return {
        ...styles,
        container: {
            maxHeight: 'min(720px, 90dvh)',
            ...styles?.container,
        },
        body: {
            overflowY: styles?.body?.overflow ? undefined : ('auto' as const),
            paddingBlock: styles?.body?.padding == null ? FORM_MODAL_BODY_PADDING_BLOCK : undefined,
            ...styles?.body,
        },
    };
}

export function FormModal({ styles, width = 720, centered = true, ...props }: DialogProps) {
    return (
        <Dialog
            {...props}
            centered={centered}
            width={width}
            styles={resolveFormModalStyles(styles)}
        />
    );
}
