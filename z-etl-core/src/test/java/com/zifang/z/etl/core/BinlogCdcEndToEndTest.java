package com.zifang.z.etl.core;

import com.github.shyiko.mysql.binlog.event.DeleteRowsEventData;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.RotateEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventMetadata;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.zifang.z.etl.core.checkpoint.Checkpoint;
import com.zifang.z.etl.core.checkpoint.InMemoryCheckpointStore;
import com.zifang.z.etl.core.engine.EtlEngine;
import com.zifang.z.etl.core.engine.EtlRunResult;
import com.zifang.z.etl.core.job.JobDescriptor;
import com.zifang.z.etl.core.job.JobDescriptorValidator;
import com.zifang.z.etl.core.job.SourceSpec;
import com.zifang.z.etl.core.job.TargetSpec;
import com.zifang.z.etl.core.pipeline.PipelineSpec;
import com.zifang.z.etl.core.runtime.HeapStateBackend;
import com.zifang.z.etl.core.runtime.PipelineExecutor;
import com.zifang.z.etl.core.runtime.PipelineRunResult;
import com.zifang.z.etl.core.spi.MapDataSourceProvider;
import com.zifang.z.etl.core.transform.ScriptSandbox;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.io.Serializable;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BinlogCdcEndToEndTest {

    private static final AtomicInteger SEQ = new AtomicInteger();

    @Test
    void linearJobAppliesCdcToH2TargetAndResumesFromCheckpoint() throws Exception {
        String db = "cdc_linear_" + SEQ.incrementAndGet();
        DataSource target = h2(db);
        exec(target, "CREATE TABLE orders (id INT PRIMARY KEY, name VARCHAR(64), amount INT)");
        exec(target, "INSERT INTO orders VALUES (1, 'old', 1)");
        exec(target, "INSERT INTO orders VALUES (3, 'gone', 3)");

        List<Event> feed = cdcFeed();
        MapDataSourceProvider provider = new MapDataSourceProvider();
        provider.register("ds-dst", target);
        provider.registerBinlogEvents("ds-src", feed);
        InMemoryCheckpointStore checkpoints = new InMemoryCheckpointStore();
        EtlEngine engine = new EtlEngine(provider, checkpoints);

        JobDescriptor descriptor = descriptor();
        JobDescriptorValidator.validate(descriptor);
        EtlRunResult first = engine.run(descriptor);
        assertEquals(3L, first.getRowsRead());
        assertEquals(3L, first.getRowsWritten());
        assertEquals("600", first.getWatermarkAfter());
        assertEquals("mysql-bin.000001", first.getWatermarkTiebreakAfter());
        assertEquals("new", query(target, "SELECT name FROM orders WHERE id = 1"));
        assertEquals("2", query(target, "SELECT CAST(id AS VARCHAR) FROM orders WHERE id = 2"));
        assertEquals("0", query(target, "SELECT CAST(COUNT(*) AS VARCHAR) FROM orders WHERE id = 3"));

        Checkpoint cp = checkpoints.load("cdc-orders");
        assertNotNull(cp);
        assertEquals("__binlog__", cp.getWatermarkColumn());
        assertEquals("LONG", cp.getWatermarkType());
        assertEquals("600", cp.getWatermarkValue());
        assertEquals("__binlog_file__", cp.getTiebreakColumn());
        assertEquals("mysql-bin.000001", cp.getTiebreakValue());

        // 第二次：同一 feed 中 <= 600 的事件全部跳过，只应用新事件
        List<Event> feed2 = new ArrayList<Event>();
        feed2.add(rotate("mysql-bin.000001", 4));
        feed2.add(tableMap(1, "shop", "orders", "id", "name", "amount"));
        feed2.add(writeRows(1, new Serializable[]{1, "dup", 0}, 100, 200));
        feed2.add(writeRows(1, new Serializable[]{4, "d", 40}, 650, 700));
        MapDataSourceProvider provider2 = new MapDataSourceProvider();
        provider2.register("ds-dst", target);
        provider2.registerBinlogEvents("ds-src", feed2);
        InMemoryCheckpointStore shared = new InMemoryCheckpointStore();
        shared.save(cp);
        EtlEngine engine2 = new EtlEngine(provider2, shared);
        EtlRunResult second = engine2.run(descriptor);
        assertEquals(1L, second.getRowsRead());
        assertEquals("700", second.getWatermarkAfter());
        assertEquals("new", query(target, "SELECT name FROM orders WHERE id = 1"));
        assertEquals("d", query(target, "SELECT name FROM orders WHERE id = 4"));
    }

    @Test
    void dagPipelineFromJobDescriptorAppliesCdcAndSavesCheckpoint() throws Exception {
        DataSource target = h2("cdc_dag_" + SEQ.incrementAndGet());
        exec(target, "CREATE TABLE orders (id INT PRIMARY KEY, name VARCHAR(64), amount INT)");
        exec(target, "INSERT INTO orders VALUES (1, 'old', 1)");
        exec(target, "INSERT INTO orders VALUES (3, 'gone', 3)");

        MapDataSourceProvider provider = new MapDataSourceProvider();
        provider.register("ds-dst", target);
        provider.registerBinlogEvents("ds-src", cdcFeed());
        InMemoryCheckpointStore checkpoints = new InMemoryCheckpointStore();
        PipelineSpec spec = PipelineSpec.fromJobDescriptor(descriptor());
        assertEquals("cdc.source", spec.getNodes().get(0).getType());
        PipelineRunResult result = new PipelineExecutor(provider, new HeapStateBackend(), new ScriptSandbox(),
                checkpoints, null).execute(spec);
        assertEquals(3L, result.getRecordsWritten());
        assertEquals("600", result.getWatermarkAfter());
        assertEquals("new", query(target, "SELECT name FROM orders WHERE id = 1"));
        assertEquals("2", query(target, "SELECT CAST(id AS VARCHAR) FROM orders WHERE id = 2"));
        assertEquals("0", query(target, "SELECT CAST(COUNT(*) AS VARCHAR) FROM orders WHERE id = 3"));
        Checkpoint cp = checkpoints.load("cdc-orders");
        assertNotNull(cp);
        assertEquals("__binlog__", cp.getWatermarkColumn());
        assertEquals("600", cp.getWatermarkValue());
        assertEquals("mysql-bin.000001", cp.getTiebreakValue());
    }

    @Test
    void validatorRejectsIncompleteCdcDescriptor() {
        JobDescriptor bad = descriptor();
        bad.getSource().getOptions().remove("database");
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> JobDescriptorValidator.validate(bad));
        assertTrue(ex.getMessage().contains("source.options.database"));

        JobDescriptor noRef = descriptor();
        noRef.getSource().setDataSourceRef(null);
        assertThrows(IllegalArgumentException.class, () -> JobDescriptorValidator.validate(noRef));

        JobDescriptor badOp = descriptor();
        badOp.getSource().getOptions().put("opColumn", "a b");
        assertThrows(IllegalArgumentException.class, () -> JobDescriptorValidator.validate(badOp));
    }

    private static JobDescriptor descriptor() {
        JobDescriptor descriptor = new JobDescriptor();
        descriptor.setName("cdc-orders");
        descriptor.setMode("auto");
        SourceSpec source = new SourceSpec();
        source.setType("cdc");
        source.setDataSourceRef("ds-src");
        Map<String, Object> options = new LinkedHashMap<String, Object>();
        options.put("database", "shop");
        options.put("table", "orders");
        options.put("idleTimeoutMs", 50);
        source.setOptions(options);
        descriptor.setSource(source);
        TargetSpec target = new TargetSpec();
        target.setType("jdbc");
        target.setDataSourceRef("ds-dst");
        target.setTable("orders");
        target.setWriteMode("cdc");
        descriptor.setTarget(target);
        descriptor.setIdempotencyKey(new ArrayList<String>(Arrays.asList("id")));
        return descriptor;
    }

    private static List<Event> cdcFeed() {
        List<Event> feed = new ArrayList<Event>();
        feed.add(rotate("mysql-bin.000001", 4));
        feed.add(tableMap(1, "shop", "orders", "id", "name", "amount"));
        feed.add(writeRows(1, new Serializable[]{2, "b", 20}, 100, 200));
        feed.add(updateRows(1, new Serializable[]{1, "old", 1}, new Serializable[]{1, "new", 10}, 300, 400));
        feed.add(deleteRows(1, new Serializable[]{3, "gone", 3}, 500, 600));
        return feed;
    }

    private static DataSource h2(String name) {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:" + name + ";DB_CLOSE_DELAY=-1");
        ds.setUser("sa");
        ds.setPassword("");
        return ds;
    }

    private static void exec(DataSource ds, String sql) throws Exception {
        try (Connection c = ds.getConnection(); Statement s = c.createStatement()) {
            s.execute(sql);
        }
    }

    private static String query(DataSource ds, String sql) throws Exception {
        try (Connection c = ds.getConnection(); Statement s = c.createStatement(); ResultSet rs = s.executeQuery(sql)) {
            if (!rs.next()) {
                return null;
            }
            String value = rs.getString(1);
            return value == null ? "null" : value;
        }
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
