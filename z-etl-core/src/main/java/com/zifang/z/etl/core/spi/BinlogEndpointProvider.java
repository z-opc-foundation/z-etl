package com.zifang.z.etl.core.spi;

/**
 * binlog 端点解析 SPI（CDC 源用；与 {@link DataSourceProvider} 分离，不强迫旧实现增加方法）。
 */
public interface BinlogEndpointProvider {

    /**
     * 按数据源引用解析 binlog 端点。
     *
     * @param dataSourceRef 数据源引用
     * @return 端点（含连接口令，仅交给连接器）
     */
    BinlogEndpoint resolveBinlog(String dataSourceRef);
}
