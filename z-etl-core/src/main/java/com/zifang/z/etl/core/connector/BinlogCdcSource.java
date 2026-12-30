package com.zifang.z.etl.core.connector;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.event.DeleteRowsEventData;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.RotateEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventMetadata;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.zifang.z.etl.core.pipeline.PipelineNode;
import com.zifang.z.etl.core.runtime.OperatorContext;
import com.zifang.z.etl.core.runtime.Record;
import com.zifang.z.etl.core.spi.BinlogEndpoint;
import com.zifang.z.etl.core.spi.BinlogEndpointProvider;
import com.zifang.z.etl.core.spi.BinlogEventFeedProvider;
import com.zifang.z.etl.core.spi.DataSourceProvider;
import com.zifang.util.db.support.Identifiers;

import java.io.Serializable;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * MySQL binlog CDC 源（ROW 模式）：消费 binlog 事件流，输出带操作列（默认 {@code __op}）的行。
 *
 * <p>位点口径 = binlog 文件名 + 事件结束位点（{@code header.nextPosition}）。
 * 断点续传按 (文件名, 位点) 跳过已消费事件；删除行保留前镜像，更新行取后镜像。
 *
 * @author zifang
 */
public class BinlogCdcSource extends AbstractPullSource {

    public static final String CHECKPOINT_COLUMN = "__binlog__";
    public static final String CHECKPOINT_TIEBREAK_COLUMN = "__binlog_file__";

    private final DataSourceProvider provider;

    private String database;
    private final Set<String> tableFilter = new HashSet<String>();
    private final Set<String> projection = new HashSet<String>();
    private String opColumn = "__op";
    private String dataSourceRef;
    private long idleTimeoutMs = 5000L;
    private int maxEvents;
    private int queueCapacity = 1024;
    private String startFilename;
    private long startPosition;
    private long serverId;

    private final Map<Long, TableInfo> tables = new HashMap<Long, TableInfo>();
    private final Deque<PendingRow> pending = new ArrayDeque<PendingRow>();
    private String currentFilename;

    private Long resumePosition;
    private String resumeFilename;
    private Long lastPosition;
    private String lastFilename;
    private long emittedRows;
    private PendingRow currentPending;

    private BlockingQueue<Event> queue;
    private BinaryLogClient client;
    private Thread clientThread;
    private volatile boolean finished;
    private volatile boolean closed;
    private volatile Throwable failure;
    private long lastActivityAt;

    public BinlogCdcSource(PipelineNode node, DataSourceProvider provider) {
        super(node);
        this.provider = provider;
    }

    @Override
    public void open(OperatorContext context) throws Exception {
        super.open(context);
        this.database = node.string("database");
        this.opColumn = node.string("opColumn", "__op");
        this.dataSourceRef = node.string("dataSourceRef");
        this.idleTimeoutMs = Math.max(0L, node.longValue("idleTimeoutMs", 5000L));
        this.maxEvents = Math.max(0, node.integer("maxEvents", 0));
        this.queueCapacity = Math.max(1, node.integer("queueCapacity", 1024));
        this.startFilename = node.string("binlogFilename");
        this.startPosition = node.longValue("binlogPosition", 0L);
        if (!Identifiers.isSafe(opColumn)) {
            throw new IllegalArgumentException("cdc.source opColumn 非法标识符: " + opColumn);
        }
        for (String t : node.strings("tables")) {
            if (!t.isEmpty()) {
                tableFilter.add(t.toLowerCase(Locale.ROOT));
            }
        }
        String singleTable = node.string("table");
        if (singleTable != null) {
            tableFilter.add(singleTable.toLowerCase(Locale.ROOT));
        }
        for (String c : node.strings("columns")) {
            if (c.isEmpty()) {
                continue;
            }
            if (!Identifiers.isSafe(c)) {
                throw new IllegalArgumentException("cdc.source columns 含非法标识符: " + c);
            }
            projection.add(c.toLowerCase(Locale.ROOT));
        }
        this.resumePosition = parseLong(resumeValue);
        this.resumeFilename = resumeTiebreak == null ? null : String.valueOf(resumeTiebreak);
        this.lastPosition = null;
        this.lastFilename = null;
        this.pending.clear();
        this.tables.clear();
        this.emittedRows = 0L;
        this.currentPending = null;
        this.finished = false;
        this.closed = false;
        this.failure = null;
        this.currentFilename = resumeFilename;

        List<Event> synthetic = provider instanceof BinlogEventFeedProvider
                ? ((BinlogEventFeedProvider) provider).events(dataSourceRef) : null;
        if (synthetic != null) {
            queue = new ArrayBlockingQueue<Event>(Math.max(1, synthetic.size()));
            queue.addAll(synthetic);
            finished = true;
            lastActivityAt = System.currentTimeMillis();
            return;
        }
        startRealClient();
    }

    private void startRealClient() throws Exception {
        if (!(provider instanceof BinlogEndpointProvider)) {
            throw new IllegalStateException("数据源解析器不支持 binlog 端点（需实现 BinlogEndpointProvider）");
        }
        BinlogEndpoint endpoint = ((BinlogEndpointProvider) provider).resolveBinlog(dataSourceRef);
        if (database == null || database.trim().isEmpty()) {
            database = endpoint.getSchema();
        }
        if (database == null || database.trim().isEmpty()) {
            throw new IllegalArgumentException("cdc.source 缺少 database（且数据源 URL 无 schema）");
        }
        if (tableFilter.isEmpty()) {
            throw new IllegalArgumentException("cdc.source 缺少 table / tables");
        }
        queue = new ArrayBlockingQueue<Event>(queueCapacity);
        client = new BinaryLogClient(endpoint.getHost(), endpoint.getPort(), endpoint.getSchema(),
                endpoint.getUsername(), endpoint.getPassword());
        serverId = node.longValue("serverId", 100000L + ThreadLocalRandom.current().nextInt(89999));
        if (serverId <= 0) {
            serverId = 100001L;
        }
        client.setServerId(serverId);
        String fromFile = resumeFilename != null ? resumeFilename : startFilename;
        long fromPos = resumePosition != null ? resumePosition.longValue() : startPosition;
        if (fromFile != null) {
            client.setBinlogFilename(fromFile);
        }
        if (fromPos > 0) {
            client.setBinlogPosition(fromPos);
        }
        client.registerEventListener(new BinaryLogClient.EventListener() {
            @Override
            public void onEvent(Event event) {
                enqueue(event);
            }
        });
        client.registerLifecycleListener(new BinaryLogClient.AbstractLifecycleListener() {
            @Override
            public void onCommunicationFailure(BinaryLogClient c, Exception ex) {
                if (failure == null) {
                    failure = ex;
                }
            }

            @Override
            public void onEventDeserializationFailure(BinaryLogClient c, Exception ex) {
                if (failure == null) {
                    failure = ex;
                }
            }

            @Override
            public void onDisconnect(BinaryLogClient c) {
                finished = true;
            }
        });
        lastActivityAt = System.currentTimeMillis();
        clientThread = new Thread(new Runnable() {
            @Override
            public void run() {
                try {
                    client.connect();
                } catch (Throwable ex) {
                    if (failure == null) {
                        failure = ex;
                    }
                } finally {
                    finished = true;
                }
            }
        }, "etl-binlog-" + node.getId());
        clientThread.setDaemon(true);
        clientThread.start();
    }

    private void enqueue(Event event) {
        if (closed) {
            return;
        }
        try {
            while (!closed) {
                if (queue.offer(event, 100, TimeUnit.MILLISECONDS)) {
                    return;
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    protected Map<String, Object> doNext() throws Exception {
        while (true) {
            if (!pending.isEmpty()) {
                PendingRow row = pending.pollFirst();
                currentPending = row;
                return row.row;
            }
            if (closed) {
                return null;
            }
            if (maxEvents > 0 && emittedRows >= maxEvents) {
                return null;
            }
            Event event = pollEvent();
            if (event == null) {
                return null;
            }
            processEvent(event);
        }
    }

    private Event pollEvent() throws Exception {
        boolean synthetic = finished && clientThread == null;
        while (true) {
            if (closed) {
                return null;
            }
            Event event = synthetic ? queue.poll() : queue.poll(100, TimeUnit.MILLISECONDS);
            if (event != null) {
                lastActivityAt = System.currentTimeMillis();
                return event;
            }
            if (synthetic) {
                return null;
            }
            if (failure != null) {
                throw new IllegalStateException("binlog 消费失败: " + failure.getMessage()
                        + "（host=" + node.string("dataSourceRef") + "）", failure);
            }
            if (closed) {
                return null;
            }
            long now = System.currentTimeMillis();
            if (finished && queue.isEmpty()) {
                return null;
            }
            if (idleTimeoutMs > 0 && now - lastActivityAt >= idleTimeoutMs) {
                return null;
            }
        }
    }

    private void processEvent(Event event) {
        if (event == null || event.getHeader() == null) {
            return;
        }
        Object rawHeader = event.getHeader();
        if (!(rawHeader instanceof EventHeaderV4)) {
            return;
        }
        EventHeaderV4 header = (EventHeaderV4) rawHeader;
        EventType type = header.getEventType();
        EventData data = event.getData();
        if (data instanceof EventDeserializer.EventDataWrapper) {
            data = ((EventDeserializer.EventDataWrapper) data).getInternal();
        }
        if (data == null) {
            return;
        }
        if (type == EventType.ROTATE || data instanceof RotateEventData) {
            RotateEventData rotate = (RotateEventData) data;
            if (rotate.getBinlogFilename() != null) {
                currentFilename = rotate.getBinlogFilename();
            }
            return;
        }
        if (type == EventType.TABLE_MAP || data instanceof TableMapEventData) {
            TableMapEventData map = (TableMapEventData) data;
            tables.put(map.getTableId(), TableInfo.of(map, projection));
            return;
        }
        long endPosition = header.getNextPosition();
        if (endPosition <= 0L) {
            endPosition = header.getPosition() + header.getEventLength();
        }
        String file = currentFilename != null ? currentFilename
                : (resumeFilename != null ? resumeFilename : "mysql-bin.000001");
        if (type != null && EventType.isWrite(type) || data instanceof WriteRowsEventData) {
            WriteRowsEventData write = (WriteRowsEventData) data;
            TableInfo info = matchTable(write.getTableId());
            if (info != null) {
                for (Serializable[] values : write.getRows()) {
                    Map<String, Object> row = mapRow(values, write.getIncludedColumns(), info, "INSERT");
                    if (row != null) {
                        pending.addLast(new PendingRow(row, file, endPosition));
                    }
                }
            }
        } else if (type != null && EventType.isUpdate(type) || data instanceof UpdateRowsEventData) {
            UpdateRowsEventData update = (UpdateRowsEventData) data;
            TableInfo info = matchTable(update.getTableId());
            if (info != null) {
                for (Map.Entry<Serializable[], Serializable[]> entry : update.getRows()) {
                    Map<String, Object> row = mapRow(entry.getValue(), update.getIncludedColumns(),
                            info, "UPDATE");
                    if (row != null) {
                        pending.addLast(new PendingRow(row, file, endPosition));
                    }
                }
            }
        } else if (type != null && EventType.isDelete(type) || data instanceof DeleteRowsEventData) {
            DeleteRowsEventData delete = (DeleteRowsEventData) data;
            TableInfo info = matchTable(delete.getTableId());
            if (info != null) {
                for (Serializable[] values : delete.getRows()) {
                    Map<String, Object> row = mapRow(values, delete.getIncludedColumns(), info, "DELETE");
                    if (row != null) {
                        pending.addLast(new PendingRow(row, file, endPosition));
                    }
                }
            }
        }
    }

    private TableInfo matchTable(long tableId) {
        TableInfo info = tables.get(tableId);
        if (info == null) {
            return null;
        }
        String db = database == null ? "" : database.toLowerCase(Locale.ROOT);
        if (!db.isEmpty() && info.database != null && !db.equals(info.database.toLowerCase(Locale.ROOT))) {
            return null;
        }
        if (!tableFilter.isEmpty()) {
            boolean matched = false;
            String tableLower = info.table == null ? "" : info.table.toLowerCase(Locale.ROOT);
            String qualified = (info.database == null ? "" : info.database.toLowerCase(Locale.ROOT))
                    + "." + tableLower;
            for (String filter : tableFilter) {
                if (filter.indexOf('.') >= 0) {
                    if (qualified.equals(filter)) {
                        matched = true;
                        break;
                    }
                } else if (tableLower.equals(filter)) {
                    matched = true;
                    break;
                }
            }
            if (!matched) {
                return null;
            }
        }
        return info;
    }

    private Map<String, Object> mapRow(Serializable[] values, BitSet included, TableInfo info, String op) {
        if (values == null) {
            return null;
        }
        Map<String, Object> row = new LinkedHashMap<String, Object>();
        int positions = included == null ? values.length : included.cardinality();
        int cursor = 0;
        for (int columnIndex = 0; columnIndex < positions; columnIndex++) {
            int column = included == null ? columnIndex : nextSetBit(included, columnIndex);
            Object value = columnIndex < values.length ? values[columnIndex] : null;
            String name = info.columnName(column);
            if (projection.isEmpty() || projection.contains(name.toLowerCase(Locale.ROOT))) {
                row.put(name, normalizeValue(value));
            }
            cursor = column;
        }
        row.put(opColumn, op);
        return row;
    }

    private static int nextSetBit(BitSet bits, int ordinal) {
        int index = -1;
        for (int i = 0; i <= ordinal; i++) {
            index = bits.nextSetBit(index + 1);
            if (index < 0) {
                return ordinal;
            }
        }
        return index;
    }

    private static Object normalizeValue(Object value) {
        if (value instanceof java.math.BigInteger) {
            return new java.math.BigDecimal((java.math.BigInteger) value);
        }
        return value;
    }

    @Override
    protected boolean passesResume(Map<String, Object> row) {
        if (currentPending == null) {
            return true;
        }
        PendingRow pendingRow = currentPending;
        currentPending = null;
        boolean pass = true;
        if (resumePosition != null) {
            if (resumeFilename != null && pendingRow.filename != null
                    && !resumeFilename.equals(pendingRow.filename)) {
                pass = pendingRow.filename.compareTo(resumeFilename) > 0;
            } else {
                pass = pendingRow.endPosition > resumePosition.longValue();
            }
        }
        if (pass) {
            lastPosition = pendingRow.endPosition;
            lastFilename = pendingRow.filename;
            emittedRows++;
        }
        return pass;
    }

    @Override
    protected long extractEventTime(Map<String, Object> row) {
        return Record.NO_EVENT_TIME;
    }

    @Override
    public String checkpointColumn() {
        return CHECKPOINT_COLUMN;
    }

    @Override
    public String checkpointType() {
        return "LONG";
    }

    @Override
    public Object checkpointValue() {
        return lastPosition;
    }

    @Override
    public String tiebreakColumn() {
        return CHECKPOINT_TIEBREAK_COLUMN;
    }

    @Override
    public Object lastTiebreakValue() {
        return lastFilename;
    }

    @Override
    public Object lastEventTimeValue() {
        return lastPosition;
    }

    @Override
    public void close() {
        closed = true;
        if (client != null) {
            try {
                client.disconnect();
            } catch (Exception ignore) {
                // 忽略关闭异常
            }
        }
        if (clientThread != null) {
            clientThread.interrupt();
            try {
                clientThread.join(1000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (queue != null) {
            queue.clear();
        }
    }

    private static Long parseLong(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Number) {
            return Long.valueOf(((Number) value).longValue());
        }
        try {
            return Long.valueOf(Long.parseLong(String.valueOf(value).trim()));
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static final class PendingRow {
        private final Map<String, Object> row;
        private final String filename;
        private final long endPosition;

        private PendingRow(Map<String, Object> row, String filename, long endPosition) {
            this.row = row;
            this.filename = filename;
            this.endPosition = endPosition;
        }
    }

    private static final class TableInfo {
        private final String database;
        private final String table;
        private final List<String> columnNames;

        private TableInfo(String database, String table, List<String> columnNames) {
            this.database = database;
            this.table = table;
            this.columnNames = columnNames;
        }

        private static TableInfo of(TableMapEventData map, Set<String> projection) {
            List<String> names = null;
            TableMapEventMetadata metadata = map.getEventMetadata();
            if (metadata != null && metadata.getColumnNames() != null
                    && !metadata.getColumnNames().isEmpty()) {
                names = new ArrayList<String>(metadata.getColumnNames());
            }
            if (names == null) {
                int count = map.getColumnTypes() == null ? 0 : map.getColumnTypes().length;
                names = new ArrayList<String>();
                for (int i = 0; i < count; i++) {
                    names.add("col" + (i + 1));
                }
            }
            return new TableInfo(map.getDatabase(), map.getTable(), Collections.unmodifiableList(names));
        }

        private String columnName(int index) {
            if (index >= 0 && index < columnNames.size()) {
                return columnNames.get(index);
            }
            return "col" + (index + 1);
        }
    }
}
