package com.zifang.z.etl.core.operator;

import com.zifang.z.etl.core.pipeline.PipelineNode;
import com.zifang.util.core.lang.StringUtil;
import com.zifang.z.etl.core.runtime.Operator;
import com.zifang.z.etl.core.runtime.OperatorContext;
import com.zifang.z.etl.core.runtime.Output;
import com.zifang.z.etl.core.runtime.Record;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Dissect 切分算子（Logstash dissect 的等价物）：用 {@code %{field}} 占位符加字面量切分文本，
 * 不写正则也能拆结构化日志。例如 {@code %{ts} %{level} [%{logger}] %{msg}}。
 */
public class DissectOperator implements Operator {

    private static final Pattern TOKEN = Pattern.compile("%\\{([^}]*)\\}");

    private final PipelineNode node;
    private final String column;
    private final String pattern;
    private final boolean dropOnNoMatch;
    private final String tagOnFailure;

    private Pattern compiled;
    private final List<String> fields = new ArrayList<String>();
    private OperatorContext context;

    public DissectOperator(PipelineNode node) {
        this.node = node;
        this.column = node.string("column");
        this.pattern = node.string("pattern");
        if (column == null || column.isEmpty()) {
            throw new IllegalArgumentException("dissect 节点 " + node.getId() + " 缺少 column");
        }
        if (pattern == null || pattern.isEmpty()) {
            throw new IllegalArgumentException("dissect 节点 " + node.getId() + " 缺少 pattern");
        }
        this.dropOnNoMatch = "drop".equalsIgnoreCase(node.string("onNoMatch", "null"));
        String tag = node.string("tagOnFailure", "");
        this.tagOnFailure = StringUtil.trimToEmpty(tag);
    }

    @Override
    public void open(OperatorContext context) {
        this.context = context;
        StringBuilder regex = new StringBuilder("^");
        Matcher m = TOKEN.matcher(pattern);
        int pos = 0;
        int fieldCount = 0;
        while (m.find()) {
            if (m.start() > pos) {
                regex.append(Pattern.quote(pattern.substring(pos, m.start())));
            }
            String name = m.group(1).trim();
            if (!name.isEmpty()) {
                fields.add(name);
                fieldCount++;
                boolean last = m.end() == pattern.length();
                regex.append(last ? "(.*)" : "(.*?)");
            } else {
                boolean last = m.end() == pattern.length();
                regex.append(last ? "(?:.*)" : "(?:.*?)");
            }
            pos = m.end();
        }
        if (pos < pattern.length()) {
            regex.append(Pattern.quote(pattern.substring(pos)));
        }
        regex.append("$");
        this.compiled = Pattern.compile(regex.toString(), Pattern.DOTALL);
        if (fieldCount == 0) {
            throw new IllegalArgumentException("dissect 节点 " + node.getId() + " pattern 至少需要一个 %{field}");
        }
    }

    @Override
    public void processElement(Record record, Output output) {
        Object value = record.row().get(column);
        Matcher matcher = compiled.matcher(value == null ? "" : String.valueOf(value));
        if (!matcher.matches()) {
            context.count("no-match");
            if (dropOnNoMatch) {
                return;
            }
            Map<String, Object> row = new LinkedHashMap<String, Object>(record.row());
            for (String f : fields) {
                row.put(f, null);
            }
            tagFailure(row);
            output.collect(record.withRow(row));
            return;
        }
        Map<String, Object> row = new LinkedHashMap<String, Object>(record.row());
        for (int i = 0; i < fields.size(); i++) {
            row.put(fields.get(i), matcher.group(i + 1));
        }
        output.collect(record.withRow(row));
    }

    private void tagFailure(Map<String, Object> row) {
        if (tagOnFailure.isEmpty()) {
            return;
        }
        Object existing = row.get(tagOnFailure);
        if (existing instanceof List) {
            @SuppressWarnings("unchecked")
            List<Object> list = new ArrayList<Object>((List<Object>) existing);
            list.add("_dissectfailure");
            row.put(tagOnFailure, list);
        } else if (existing == null || String.valueOf(existing).isEmpty()) {
            row.put(tagOnFailure, "_dissectfailure");
        } else {
            row.put(tagOnFailure, existing + "," + "_dissectfailure");
        }
    }

    @Override
    public void processWatermark(long watermark) {
        // 无状态
    }

    @Override
    public void onTimer(long timestamp, String timerName) {
        // 无定时器
    }

    @Override
    public void close() {
        // 无资源
    }

    @Override
    public String operatorId() {
        return node.getId();
    }
}
