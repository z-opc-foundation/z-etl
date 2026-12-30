package com.zifang.z.etl.core.connector;

import com.github.shyiko.mysql.binlog.event.DeleteRowsEventData;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.RotateEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventMetadata;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.zifang.z.etl.core.pipeline.OperatorType;
import com.zifang.z.etl.core.pipeline.PipelineNode;
import com.zifang.z.etl.core.runtime.OperatorContext;
import com.zifang.z.etl.core.runtime.Record;
import com.zifang.z.etl.core.spi.BinlogEndpoint;
import com.zifang.z.etl.core.spi.MapDataSourceProvider;
import org.junit.jupiter.api.Test;

import java.io.Serializable;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BinlogCdcSourceTest {

    @Test
    void parsesMysqlAndMariadbJdbcUrlsWithoutLeakingPassword() {
        BinlogEndpoint mysql = BinlogEndpoint.parseJdbcUrl(
                "jdbc:mysql://db.local:3307/shop?useSSL=false", "etl", "s3cret");
        assertEquals("db.local", mysql.getHost());
        assertEquals(3307, mysql.getPort());
        assertEquals("shop", mysql.getSchema());
        assertEquals("etl", mysql.getUsername());
        assertEquals("s3cret", mysql.getPassword());
        assertFalse(mysql.toString().contains("s3cret"));

        BinlogEndpoint mariadb = BinlogEndpoint.parseJdbcUrl(
                "jdbc:mariadb://10.0.0.5/orders", "u", "p");
        assertEquals("10.0.0.5", mariadb.getHost());
        assertEquals(3306, mariadb.getPort());
        assertEquals("orders", mariadb.getSchema());

        BinlogEndpoint noSchema = BinlogEndpoint.parseJdbcUrl("jdbc:mysql://h:3306", null, null);
        assertNull(noSchema.getSchema());

        assertThrows(IllegalArgumentException.class,
                () -> BinlogEndpoint.parseJdbcUrl("jdbc:h2:mem:x", "u", "p"));
        assertThrows(IllegalArgumentException.class,
                () -> BinlogEndpoint.parseJdbcUrl("jdbc:mysql://h:abc/db", "u", "p"));
        assertThrows(IllegalArgumentException.class,
                () -> BinlogEndpoint.parseJdbcUrl(null, "u", "p"));
    }

    @Test
    void capturesInsertUpdateDeleteWithTableMapProjectionAndFiltering() throws Exception {
        List<Event> feed = new ArrayList<Event>();
        feed.add(rotate("mysql-bin.000001", 4));
        feed.add(tableMap(1, "shop", "orders", "id", "name", "amount"));
        feed.add(tableMap(2, "shop", "users", "id", "nick"));
        feed.add(writeRows(1, new Serializable[]{1, "a", 10}, 100, 200));
        feed.add(writeRows(2, new Serializable[]{9, "u"}, 200, 250));
        feed.add(updateRows(1, new Serializable[]{1, "a", 10}, new Serializable[]{1, "b", 20}, 300, 400));
        feed.add(deleteRows(1, new Serializable[]{1, "b", 20}, 500, 600));
        feed.add(xid(650));

        MapDataSourceProvider provider = new MapDataSourceProvider();
        provider.registerBinlogEvents("ds-src", feed);
        BinlogCdcSource source = new BinlogCdcSource(node("shop", "orders", null), provider);
        source.open(new OperatorContext("src", null, null));
        List<Map<String, Object>> rows = drain(source);

        assertEquals(3, rows.size());
        assertEquals(1, rows.get(0).get("id"));
        assertEquals("a", rows.get(0).get("name"));
        assertEquals("INSERT", rows.get(0).get("__op"));
        assertEquals("b", rows.get(1).get("name"));
        assertEquals(20, rows.get(1).get("amount"));
        assertEquals("UPDATE", rows.get(1).get("__op"));
        assertEquals("DELETE", rows.get(2).get("__op"));
        assertEquals("mysql-bin.000001", source.lastTiebreakValue());
        assertEquals(600L, source.checkpointValue());
        assertEquals("__binlog__", source.checkpointColumn());
        assertEquals("__binlog_file__", source.tiebreakColumn());
    }

    @Test
    void supportsColumnProjectionAndCustomOpColumn() throws Exception {
        List<Event> feed = new ArrayList<Event>();
        feed.add(rotate("mysql-bin.000001", 4));
        feed.add(tableMap(1, "shop", "orders", "id", "name", "amount"));
        feed.add(writeRows(1, new Serializable[]{1, "a", 10}, 100, 200));

        MapDataSourceProvider provider = new MapDataSourceProvider();
        provider.registerBinlogEvents("ds-src", feed);
        PipelineNode node = node("shop", "orders", Arrays.asList("id", "name"));
        node.getConfig().put("opColumn", "op");
        BinlogCdcSource source = new BinlogCdcSource(node, provider);
        source.open(new OperatorContext("src", null, null));
        List<Map<String, Object>> rows = drain(source);

        assertEquals(1, rows.size());
        assertEquals(1, rows.get(0).get("id"));
        assertEquals("a", rows.get(0).get("name"));
        assertNull(rows.get(0).get("amount"));
        assertEquals("INSERT", rows.get(0).get("op"));
        assertNull(rows.get(0).get("__op"));
    }

    @Test
    void skipsEventsAtOrBeforeResumePositionAndContinuesAfterRotation() throws Exception {
        List<Event> feed = new ArrayList<Event>();
        feed.add(rotate("mysql-bin.000001", 4));
        feed.add(tableMap(1, "shop", "orders", "id", "name", "amount"));
        feed.add(writeRows(1, new Serializable[]{1, "a", 10}, 100, 200));
        feed.add(writeRows(1, new Serializable[]{2, "b", 20}, 200, 300));
        feed.add(rotate("mysql-bin.000002", 4));
        feed.add(writeRows(1, new Serializable[]{3, "c", 30}, 300, 400));

        MapDataSourceProvider provider = new MapDataSourceProvider();
        provider.registerBinlogEvents("ds-src", feed);
        BinlogCdcSource source = new BinlogCdcSource(node("shop", "orders", null), provider);
        source.setResume(200L, "mysql-bin.000001");
        source.open(new OperatorContext("src", null, null));
        List<Map<String, Object>> rows = drain(source);

        assertEquals(2, rows.size());
        assertEquals(2, rows.get(0).get("id"));
        assertEquals(3, rows.get(1).get("id"));
        assertEquals("mysql-bin.000002", source.lastTiebreakValue());
        assertEquals(400L, source.checkpointValue());

        MapDataSourceProvider provider2 = new MapDataSourceProvider();
        provider2.registerBinlogEvents("ds-src", feed);
        BinlogCdcSource source2 = new BinlogCdcSource(node("shop", "orders", null), provider2);
        source2.setResume(400L, "mysql-bin.000002");
        source2.open(new OperatorContext("src", null, null));
        assertTrue(drain(source2).isEmpty());
        assertNull(source2.checkpointValue());
    }

    @Test
    void rejectsInvalidConfig() {
        MapDataSourceProvider provider = new MapDataSourceProvider();
        provider.registerBinlogEvents("ds-src", new ArrayList<Event>());
        PipelineNode bad = new PipelineNode("src", OperatorType.CDC_SOURCE);
        bad.getConfig().put("dataSourceRef", "ds-src");
        bad.getConfig().put("database", "shop");
        bad.getConfig().put("table", "orders");
        bad.getConfig().put("opColumn", "bad op");
        BinlogCdcSource source = new BinlogCdcSource(bad, provider);
        assertThrows(IllegalArgumentException.class,
                () -> source.open(new OperatorContext("src", null, null)));
    }

    private static List<Map<String, Object>> drain(BinlogCdcSource source) throws Exception {
        List<Map<String, Object>> rows = new ArrayList<Map<String, Object>>();
        Record record;
        while ((record = source.next()) != null) {
            rows.add(record.row());
        }
        source.close();
        return rows;
    }

    private static PipelineNode node(String database, String table, List<String> columns) {
        PipelineNode node = new PipelineNode("src", OperatorType.CDC_SOURCE);
        node.getConfig().put("dataSourceRef", "ds-src");
        node.getConfig().put("database", database);
        node.getConfig().put("table", table);
        node.getConfig().put("idleTimeoutMs", 50);
        if (columns != null) {
            node.getConfig().put("columns", new ArrayList<String>(columns));
        }
        return node;
    }

    private static Event rotate(String file, long pos) {
        RotateEventData data = new RotateEventData();
        data.setBinlogFilename(file);
        data.setBinlogPosition(pos);
        return new Event(header(EventType.ROTATE, 10, pos), data);
    }

    private static Event tableMap(long id, String db, String table, String... columns) {
        TableMapEventData data = new TableMapEventData();
        data.setTableId(id);
        data.setDatabase(db);
        data.setTable(table);
        data.setColumnTypes(new byte[columns.length]);
        TableMapEventMetadata metadata = new TableMapEventMetadata();
        metadata.setColumnNames(Arrays.asList(columns));
        data.setEventMetadata(metadata);
        return new Event(header(EventType.TABLE_MAP, 20, 50), data);
    }

    private static Event writeRows(long tableId, Serializable[] row, long pos, long next) {
        WriteRowsEventData data = new WriteRowsEventData();
        data.setTableId(tableId);
        data.setIncludedColumns(allBits(row.length));
        List<Serializable[]> rows = new ArrayList<Serializable[]>();
        rows.add(row);
        data.setRows(rows);
        return new Event(header(EventType.WRITE_ROWS, pos, next), data);
    }

    private static Event updateRows(long tableId, Serializable[] before, Serializable[] after, long pos, long next) {
        UpdateRowsEventData data = new UpdateRowsEventData();
        data.setTableId(tableId);
        data.setIncludedColumnsBeforeUpdate(allBits(before.length));
        data.setIncludedColumns(allBits(after.length));
        List<Map.Entry<Serializable[], Serializable[]>> rows =
                new ArrayList<Map.Entry<Serializable[], Serializable[]>>();
        rows.add(new AbstractMap.SimpleEntry<Serializable[], Serializable[]>(before, after));
        data.setRows(rows);
        return new Event(header(EventType.UPDATE_ROWS, pos, next), data);
    }

    private static Event deleteRows(long tableId, Serializable[] row, long pos, long next) {
        DeleteRowsEventData data = new DeleteRowsEventData();
        data.setTableId(tableId);
        data.setIncludedColumns(allBits(row.length));
        List<Serializable[]> rows = new ArrayList<Serializable[]>();
        rows.add(row);
        data.setRows(rows);
        return new Event(header(EventType.DELETE_ROWS, pos, next), data);
    }

    private static Event xid(long pos) {
        return new Event(header(EventType.XID, pos, pos), null);
    }

    private static EventHeaderV4 header(EventType type, long pos, long next) {
        EventHeaderV4 header = new EventHeaderV4();
        header.setEventType(type);
        header.setTimestamp(1700000000000L);
        header.setEventLength(Math.max(1L, next - pos));
        header.setNextPosition(next);
        return header;
    }

    private static BitSet allBits(int count) {
        BitSet bits = new BitSet();
        bits.set(0, count);
        return bits;
    }
}
