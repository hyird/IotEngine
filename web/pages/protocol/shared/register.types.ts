/** Modbus、MC 和 FINS 的寄存器数据类型。 */
export type RegisterDataType =
    | 'BOOL'
    | 'INT16'
    | 'UINT16'
    | 'INT32'
    | 'UINT32'
    | 'FLOAT32'
    | 'INT64'
    | 'UINT64'
    | 'DOUBLE';

/** 寄存器字节序 */
export type RegisterByteOrder =
    | 'BIG_ENDIAN'
    | 'LITTLE_ENDIAN'
    | 'BIG_ENDIAN_BYTE_SWAP'
    | 'LITTLE_ENDIAN_BYTE_SWAP';
