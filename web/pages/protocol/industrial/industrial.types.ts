import type { DeviceTypeCommonConfig } from '../shared/device_type.types';
import type { RegisterByteOrder, RegisterDataType } from '../shared/register.types';

export type IndustrialProtocol = 'MC' | 'FINS' | 'DLT645';

export interface IndustrialPoint {
    id: string;
    name: string;
    /** 分组名称；支持组内混排与跨组拖动。 */
    group?: string;
    unit?: string;
    dataType: RegisterDataType | 'BCD' | 'BCD_SIGNED' | 'HEX';
    area?: string;
    address?: number;
    bit?: number;
    byteOrder?: RegisterByteOrder;
    decimals?: number;
    identifier?: string;
    length?: number;
    digits?: number;
    writable?: boolean;
}

export interface IndustrialConfig extends DeviceTypeCommonConfig {
    connection: {
        frame?: '3E' | '4E';
        network?: number;
        station?: number;
        moduleIo?: number;
        multidrop?: number;
        monitoringTimer?: number;
        sourceNetwork?: number;
        sourceNode?: number;
        sourceUnit?: number;
        destinationNetwork?: number;
        destinationNode?: number;
        destinationUnit?: number;
        version?: '1997' | '2007';
        wakeupBytes?: number;
        writePassword?: string;
        operatorCode?: string;
    };
    points: IndustrialPoint[];
}

export type Dlt645PointCreateDto = Omit<IndustrialPoint, 'id'> & { visible?: boolean };
