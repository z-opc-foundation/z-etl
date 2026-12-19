package com.zifang.z.etl.core;

import com.zifang.z.etl.core.operator.SinkOperators;
import com.zifang.z.etl.core.pipeline.PipelineParser;
import com.zifang.z.etl.core.runtime.HeapStateBackend;
import com.zifang.z.etl.core.runtime.Operator;
import com.zifang.z.etl.core.runtime.PipelineExecutor;
import com.zifang.z.etl.core.runtime.PipelineRunResult;
import com.zifang.z.etl.core.spi.MapDataSourceProvider;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GrokDissectOperatorTest {

    private final Map<String, Operator> captured = new LinkedHashMap<String, Operator>();

    private PipelineRunResult run(String yaml) throws Exception {
        captured.clear();
        return new PipelineExecutor(new MapDataSourceProvider(), new HeapStateBackend())
                .execute(PipelineParser.parse(yaml), captured);
    }

    private List<Map<String, Object>> rowsOf(String sinkId) {
        return ((SinkOperators.CollectSink) captured.get(sinkId)).rows();
    }

    @Test
    void grok内置语法解析日志并类型归一化() throws Exception {
        PipelineRunResult result = run(""
                + "name: grok-demo\n"
                + "nodes:\n"
                + "  - id: src\n"
                + "    type: inline.source\n"
                + "    config:\n"
                + "      rows:\n"
                + "        - {message: '2026-12-19 10:00:00 ERROR req=42 cost=12.5 client=10.0.0.8 boom'}\n"
                + "        - {message: 'not a matching line'}\n"
                + "  - id: parse\n"
                + "    type: grok\n"
                + "    config:\n"
                + "      column: message\n"
                + "      pattern: '%{TIMESTAMP_ISO8601:ts} %{LOGLEVEL:sev} req=%{INT:req:int} cost=%{NUMBER:cost:float} client=%{IP:client} %{GREEDYDATA:reason}'\n"
                + "      tagOnFailure: tags\n"
                + "  - id: out\n"
                + "    type: collect.sink\n"
                + "edges:\n"
                + "  - {from: src, to: parse}\n"
                + "  - {from: parse, to: out}\n");
        List<Map<String, Object>> rows = rowsOf("out");
        assertEquals(2, rows.size());
        Map<String, Object> hit = rows.get(0);
        assertEquals("2026-12-19 10:00:00", hit.get("ts"));
        assertEquals("ERROR", hit.get("sev"));
        assertEquals(Long.valueOf(42L), hit.get("req"));
        assertEquals(Double.valueOf(12.5), hit.get("cost"));
        assertEquals("10.0.0.8", hit.get("client"));
        assertEquals("boom", hit.get("reason"));
        Map<String, Object> miss = rows.get(1);
        assertEquals("_grokparsefailure", miss.get("tags"));
        assertEquals(null, miss.get("ts"));
        assertEquals(Long.valueOf(1L), result.getNodeMetrics().get("parse").get("no-match"));
    }

    @Test
    void grok自定义patterns与丢行模式() throws Exception {
        run(""
                + "name: grok-custom\n"
                + "nodes:\n"
                + "  - id: src\n"
                + "    type: inline.source\n"
                + "    config:\n"
                + "      rows:\n"
                + "        - {message: 'ORD-20261219-9 ok'}\n"
                + "        - {message: 'bad'}\n"
                + "  - id: parse\n"
                + "    type: grok\n"
                + "    config:\n"
                + "      column: message\n"
                + "      onNoMatch: drop\n"
                + "      patterns:\n"
                + "        ORDER_ID: 'ORD-[0-9]{8}-[0-9]+'\n"
                + "      pattern: '%{ORDER_ID:order} %{WORD:status}'\n"
                + "  - id: out\n"
                + "    type: collect.sink\n"
                + "edges:\n"
                + "  - {from: src, to: parse}\n"
                + "  - {from: parse, to: out}\n");
        List<Map<String, Object>> rows = rowsOf("out");
        assertEquals(1, rows.size());
        assertEquals("ORD-20261219-9", rows.get(0).get("order"));
        assertEquals("ok", rows.get(0).get("status"));
    }

    @Test
    void grok未知语法在打开时报错() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> run(""
                + "name: grok-bad\n"
                + "nodes:\n"
                + "  - id: src\n"
                + "    type: inline.source\n"
                + "    config: {rows: [{message: x}]}\n"
                + "  - id: parse\n"
                + "    type: grok\n"
                + "    config: {column: message, pattern: '%{NOPE:x}'}\n"
                + "  - id: out\n"
                + "    type: collect.sink\n"
                + "edges:\n"
                + "  - {from: src, to: parse}\n"
                + "  - {from: parse, to: out}\n"));
        assertTrue(e.getMessage().contains("未知语法"), e.getMessage());
    }

    @Test
    void dissect按占位符与字面量切分结构化日志() throws Exception {
        run(""
                + "name: dissect-demo\n"
                + "nodes:\n"
                + "  - id: src\n"
                + "    type: inline.source\n"
                + "    config:\n"
                + "      rows:\n"
                + "        - {message: '2026-12-19 10:00:00 [INFO] app - order created'}\n"
                + "        - {message: 'garbage'}\n"
                + "  - id: parse\n"
                + "    type: dissect\n"
                + "    config:\n"
                + "      column: message\n"
                + "      pattern: '%{ts} [%{level}] %{app} - %{msg}'\n"
                + "      tagOnFailure: tags\n"
                + "  - id: out\n"
                + "    type: collect.sink\n"
                + "edges:\n"
                + "  - {from: src, to: parse}\n"
                + "  - {from: parse, to: out}\n");
        List<Map<String, Object>> rows = rowsOf("out");
        assertEquals(2, rows.size());
        assertEquals("2026-12-19 10:00:00", rows.get(0).get("ts"));
        assertEquals("INFO", rows.get(0).get("level"));
        assertEquals("app", rows.get(0).get("app"));
        assertEquals("order created", rows.get(0).get("msg"));
        assertEquals("_dissectfailure", rows.get(1).get("tags"));
    }
}
