import { StyleProvider } from '@ant-design/cssinjs';
import { App, ConfigProvider } from 'antd';
import zhCN from 'antd/es/locale/zh_CN';
import ReactDOM from 'react-dom/client';
import { ErrorBoundary } from './components/error_boundary';
import { APP_NAME } from './config/app';
import { appTheme } from './config/theme';
import { configureSessionRefresh } from './lib/http';
import { refreshAccessToken } from './pages/login/login.service';
import { MessageContextBridge } from './providers/message_context_bridge';
import { TanStackQueryProvider } from './providers/tan_stack_query_provider';
import { AppRoutes } from './routes';
import './styles/index.css';

configureSessionRefresh(refreshAccessToken);

const rootElement = document.getElementById('root');
if (!rootElement) throw new Error('Root element #root not found in DOM');

document.title = APP_NAME;

const loadingElement = document.getElementById('app-loading-text');
if (loadingElement) {
    loadingElement.textContent = `${APP_NAME} 正在加载`;
}

const dismissSplash = () => {
    const splash = document.getElementById('app-loading');
    if (!splash) return;
    splash.classList.add('is-ready');
    const animations = typeof splash.getAnimations === 'function' ? splash.getAnimations() : [];
    if (animations.length === 0) {
        splash.remove();
        return;
    }
    splash.addEventListener('transitionend', () => splash.remove(), { once: true });
    window.setTimeout(() => splash.remove(), 400);
};

ReactDOM.createRoot(rootElement).render(
    <ErrorBoundary>
        <StyleProvider hashPriority="low" layer>
            <ConfigProvider locale={zhCN} theme={appTheme}>
                <App>
                    <MessageContextBridge />
                    <TanStackQueryProvider>
                        <AppRoutes />
                    </TanStackQueryProvider>
                </App>
            </ConfigProvider>
        </StyleProvider>
    </ErrorBoundary>
);

requestAnimationFrame(dismissSplash);
