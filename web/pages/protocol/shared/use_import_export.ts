import { App } from 'antd';
import { useCallback, useEffect, useRef, useState } from 'react';
import { parseProtocolImport } from '../protocol.schema';
import type { CreateProtocolConfigDto, ProtocolType } from '../protocol.types';
import { loadProtocolExportData, useProtocolConfigImport } from './import_export.service';

export function useProtocolImportExport(protocol: ProtocolType) {
    const { message } = App.useApp();
    const importConfigs = useProtocolConfigImport();
    const fileInputRef = useRef<HTMLInputElement | null>(null);
    const [exporting, setExporting] = useState(false);
    const [importing, setImporting] = useState(false);
    const exportConfigs = useCallback(async () => {
        setExporting(true);
        try {
            const exportData = await loadProtocolExportData(protocol);
            if (!exportData.length) {
                message.warning('没有可导出的配置');
                return;
            }
            const json = JSON.stringify(exportData, null, 2);
            const blob = new Blob([json], { type: 'application/json' });
            const url = URL.createObjectURL(blob);
            const date = new Date().toISOString().slice(0, 10).replace(/-/g, '');
            const a = document.createElement('a');
            a.href = url;
            a.download = `${protocol}_configs_${date}.json`;
            a.style.display = 'none';
            document.body.appendChild(a);
            a.click();
            a.remove();
            window.setTimeout(() => URL.revokeObjectURL(url), 1000);
            message.success(`已导出 ${exportData.length} 条配置`);
        } catch (error) {
            const reason = error instanceof Error ? error.message : '未知错误';
            message.error(`导出失败：${reason}`);
        } finally {
            setExporting(false);
        }
    }, [protocol, message]);
    const processImport = useCallback(
        async (file: File) => {
            setImporting(true);
            try {
                const text = await file.text();
                let items: CreateProtocolConfigDto[];
                try {
                    items = parseProtocolImport(text, protocol);
                } catch (error) {
                    message.error(error instanceof Error ? error.message : '未知错误');
                    return;
                }
                const result = await importConfigs(items);
                if (result.success === result.total) {
                    const renameInfo =
                        result.renamed.length > 0 ? `\n重命名：${result.renamed.join('、')}` : '';
                    message.success(`成功导入 ${result.success} 条配置${renameInfo}`);
                } else {
                    const failInfo = result.failed.map((f) => `${f.name}(${f.reason})`).join('、');
                    message.warning(
                        `导入完成：${result.success}/${result.total} 成功${failInfo ? `，失败：${failInfo}` : ''}`
                    );
                }
            } catch (error) {
                const reason = error instanceof Error ? error.message : '未知错误';
                message.error(`导入失败：${reason}`);
            } finally {
                setImporting(false);
                if (fileInputRef.current) fileInputRef.current.value = '';
            }
        },
        [protocol, message, importConfigs]
    );
    const triggerImport = useCallback(() => {
        if (!fileInputRef.current) {
            const input = document.createElement('input');
            input.type = 'file';
            input.accept = '.json';
            input.style.display = 'none';
            document.body.appendChild(input);
            fileInputRef.current = input;
        }
        fileInputRef.current.onchange = (event) => {
            const file = (event.target as HTMLInputElement).files?.[0];
            if (file) processImport(file);
        };
        fileInputRef.current.click();
    }, [processImport]);
    useEffect(() => {
        return () => {
            if (fileInputRef.current) {
                fileInputRef.current.remove();
                fileInputRef.current = null;
            }
        };
    }, []);
    return { exportConfigs, triggerImport, exporting, importing };
}
