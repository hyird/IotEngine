import type { ModalProps } from 'antd';
import { Modal, theme } from 'antd';
import type { CSSProperties } from 'react';

const modalContainerStyle: CSSProperties = {
    maxHeight: 'min(720px, 90dvh)',
    display: 'flex',
    flexDirection: 'column',
    overflow: 'hidden',
    padding: 0,
};

const FORM_MODAL_WIDTH = 720;
/** 内容区上下内边距；吸顶内容据此覆盖滚动区顶部留白。 */
export const FORM_MODAL_BODY_PADDING_BLOCK = 20;

export function resolveFormModalStyles(
    styles: ModalProps['styles'],
    token: { colorBgContainer: string; colorSplit: string }
): ModalProps['styles'] {
    const customStyles = typeof styles === 'function' ? undefined : styles;
    const modalBodyStyle: CSSProperties = {
        flex: '1 1 auto',
        minHeight: 0,
        overflowX: 'hidden',
        overflowY: 'auto',
        padding: `${FORM_MODAL_BODY_PADDING_BLOCK}px 24px`,
        background: token.colorBgContainer,
    };
    const modalHeaderStyle: CSSProperties = {
        flex: '0 0 auto',
        margin: 0,
        padding: '18px 24px 16px',
        borderBottom: `1px solid ${token.colorSplit}`,
    };
    const modalFooterStyle: CSSProperties = {
        flex: '0 0 auto',
        margin: 0,
        padding: '14px 24px 16px',
        borderTop: `1px solid ${token.colorSplit}`,
    };
    return {
        ...customStyles,
        container: {
            ...modalContainerStyle,
            ...customStyles?.container,
        },
        header: {
            ...modalHeaderStyle,
            ...customStyles?.header,
        },
        body: {
            ...modalBodyStyle,
            ...customStyles?.body,
        },
        footer: {
            ...modalFooterStyle,
            ...customStyles?.footer,
        },
    } as ModalProps['styles'];
}

export function FormModal(props: ModalProps) {
    const { styles, centered = true, width = FORM_MODAL_WIDTH, ...rest } = props;
    const { token } = theme.useToken();

    return (
        <Modal
            {...rest}
            centered={centered}
            width={width}
            styles={resolveFormModalStyles(styles, token)}
        />
    );
}
