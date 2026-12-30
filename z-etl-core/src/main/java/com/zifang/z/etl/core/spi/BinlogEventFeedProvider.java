package com.zifang.z.etl.core.spi;

import com.github.shyiko.mysql.binlog.event.Event;

import java.util.List;

/**
 * 合成 binlog 事件供给（仅测试 / 本地夹具用：不连 MySQL 也能驱动 CDC 源）。
 */
public interface BinlogEventFeedProvider {

    /**
     * 取该数据源引用登记的合成事件；未登记返回 {@code null}。
     */
    List<Event> events(String dataSourceRef);
}
