import { lazy } from 'react';

const ExternalIoConfigPage = lazy(() => import('./external_io/config_page'));
const IndustrialConfigPage = lazy(() => import('./industrial/config_page'));
const ModbusConfigPage = lazy(() => import('./modbus/config_page'));
const MqttConfigPage = lazy(() => import('./mqtt/config_page'));
const S7ConfigPage = lazy(() => import('./s7/config_page'));
const SL651ConfigPage = lazy(() => import('./sl651/config_page'));

export const protocolConfigPages = {
    sl651: <SL651ConfigPage />,
    modbus: <ModbusConfigPage />,
    s7: <S7ConfigPage />,
    dlt645: <IndustrialConfigPage key="DLT645" protocol="DLT645" />,
    fins: <IndustrialConfigPage key="FINS" protocol="FINS" />,
    mqtt: <MqttConfigPage />,
    mc: <IndustrialConfigPage key="MC" protocol="MC" />,
    external_io: <ExternalIoConfigPage />,
};
