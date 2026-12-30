package com.zifang.z.etl.core.spi;

import javax.sql.DataSource;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 内存版数据源解析器（本地夹具 / 单机起步形态）。
 *
 * <p>纪律口径：M1 单机线程池起步、不做分布式 master-worker（卡面纪律），
 * 生产形态下由 z-dms 提供实现；本实现供本地/测试环境与「双数据源都在本进程」的场景使用。
 *
 * @author zifang
 */
public class MapDataSourceProvider implements DataSourceProvider, BinlogEndpointProvider, BinlogEventFeedProvider {

    private final Map<String, DataSource> dataSources = new LinkedHashMap<String, DataSource>();
    private final Map<String, BinlogEndpoint> endpoints = new LinkedHashMap<String, BinlogEndpoint>();
    private final Map<String, java.util.List<com.github.shyiko.mysql.binlog.event.Event>> events =
            new LinkedHashMap<String, java.util.List<com.github.shyiko.mysql.binlog.event.Event>>();

    public MapDataSourceProvider register(String ref, DataSource dataSource) {
        dataSources.put(ref, dataSource);
        return this;
    }

    /** 登记 CDC binlog 端点（测试 / 本地内存形态）。 */
    public MapDataSourceProvider registerBinlog(String ref, BinlogEndpoint endpoint) {
        endpoints.put(ref, endpoint);
        return this;
    }

    /** 登记合成 binlog 事件（测试 / 本地夹具）。 */
    public MapDataSourceProvider registerBinlogEvents(String ref,
            java.util.List<com.github.shyiko.mysql.binlog.event.Event> feed) {
        events.put(ref, feed);
        return this;
    }

    @Override
    public java.util.List<com.github.shyiko.mysql.binlog.event.Event> events(String dataSourceRef) {
        return events.get(dataSourceRef);
    }

    @Override
    public BinlogEndpoint resolveBinlog(String dataSourceRef) {
        BinlogEndpoint endpoint = endpoints.get(dataSourceRef);
        if (endpoint == null) {
            throw new IllegalArgumentException("binlog 数据源引用不存在: " + dataSourceRef);
        }
        return endpoint;
    }

    @Override
    public DataSource resolve(String dataSourceRef) {
        DataSource dataSource = dataSources.get(dataSourceRef);
        if (dataSource == null) {
            throw new IllegalArgumentException("数据源引用不存在: " + dataSourceRef
                    + "（已登记: " + String.join(", ", dataSources.keySet()) + "）");
        }
        return dataSource;
    }
}
