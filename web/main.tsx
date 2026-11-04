import { StyleProvider } from '@ant-design/cssinjs';
import { App, ConfigProvider } from 'antd';
import zhCN from 'antd/es/locale/zh_CN';
import ReactDOM from 'react-dom/client';
import { ErrorBoundary } from './components/error_boundary';
import { APP_NAME } from './config/app';
import { configureSessionRefresh } from './lib/http';
import { configureEdgeDebugConnection } from './pages/edge_node/edge_node.service';
import { refreshAccessToken } from './pages/login/login.service';
import { MessageContextBridge } from './providers/message_context_bridge';
import { TanStackQueryProvider } from './providers/tan_stack_query_provider';
import { AppRoutes } from './routes';
import './styles/index.css';

configureSessionRefresh(refreshAccessToken);
configureEdgeDebugConnection();

const rootElement = document.getElementById('root');
if (!rootElement) throw new Error('Root element #root not found in DOM');

document.title = APP_NAME;

const loadingElement = document.getElementById('app-loading-text');
if (loadingElement) {
    loadingElement.textContent = `${APP_NAME} 正在加载`;
}

ReactDOM.createRoot(rootElement).render(
    <ErrorBoundary>
        <StyleProvider hashPriority="low" layer>
            <ConfigProvider locale={zhCN}>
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
