package com.zifang.z.etl.core.operator;

import com.zifang.z.etl.core.pipeline.PipelineNode;
import com.zifang.util.core.lang.StringUtil;
import com.zifang.z.etl.core.runtime.Operator;
import com.zifang.z.etl.core.runtime.OperatorContext;
import com.zifang.z.etl.core.runtime.Output;
import com.zifang.z.etl.core.runtime.Record;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Grok 解析算子（Logstash grok 的轻量等价物）：用 {@code %{SYNTAX:FIELD:TYPE}} 书写模式，
 * 内置常见语法（WORD/NUMBER/INT/LOGLEVEL/IP/UUID/TIMESTAMP_ISO8601/GREEDYDATA 等），
 * 支持 {@code patterns} 自定义语法覆盖或扩展；捕获字段按 TYPE 归一化落列。
 *
 * <pre>
 * - id: parse
 *   type: grok
 *   config:
 *     column: message
 *     pattern: "%{TIMESTAMP_ISO8601:ts} %{LOGLEVEL:level} %{GREEDYDATA:msg}"
 *     tagOnFailure: tags
 *     onNoMatch: null   # null | drop
 * </pre>
 */
public class GrokOperator implements Operator {

    private static final Pattern GROK_TOKEN = Pattern.compile("%\\{([^}:]+)(?::([^}:]+))?(?::([^}]+))?\\}");
    private static final Map<String, String> BUILTIN = new LinkedHashMap<String, String>();

    static {
        BUILTIN.put("WORD", "\\b\\w+\\b");
        BUILTIN.put("NOTSPACE", "\\S+");
        BUILTIN.put("SPACE", "\\s*");
        BUILTIN.put("DATA", ".*?");
        BUILTIN.put("GREEDYDATA", ".*");
        BUILTIN.put("NUMBER", "[+-]?(?:[0-9]+(?:\\.[0-9]+)?|\\.[0-9]+)");
        BUILTIN.put("BASE10NUM", "[+-]?(?:[0-9]+(?:\\.[0-9]+)?|\\.[0-9]+)");
        BUILTIN.put("INT", "[+-]?(?:[0-9]+)");
        BUILTIN.put("POSINT", "\\b(?:[1-9][0-9]*)\\b");
        BUILTIN.put("IPV4", "(?:[0-9]{1,3}\\.){3}[0-9]{1,3}");
        BUILTIN.put("IPV6", "(?:[0-9a-fA-F]{0,4}:){2,7}[0-9a-fA-F]{0,4}");
        BUILTIN.put("IP", "(?:IPV4|IPV6)");
        BUILTIN.put("HOSTNAME", "[a-zA-Z0-9][a-zA-Z0-9.-]*");
        BUILTIN.put("IPORHOST", "(?:IP|HOSTNAME)");
        BUILTIN.put("UNIXPATH", "(?:/[\\w_%!$@:.,+~-]*)+");
        BUILTIN.put("HOST", "(?:IPORHOST|UNIXPATH)");
        BUILTIN.put("UUID", "[A-Fa-f0-9]{8}-(?:[A-Fa-f0-9]{4}-){3}[A-Fa-f0-9]{12}");
        BUILTIN.put("EMAILADDRESS", "[a-zA-Z0-9_.+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}");
        BUILTIN.put("TIMESTAMP_ISO8601",
                "\\d{4}-\\d{2}-\\d{2}[T ]\\d{2}:\\d{2}:\\d{2}(?:[.,]\\d+)?(?:Z|[+-]\\d{2}:?\\d{2})?");
        BUILTIN.put("HTTPDATE", "\\d{2}/[A-Za-z]{3}/\\d{4}:\\d{2}:\\d{2}:\\d{2} [+-]\\d{4}");
        BUILTIN.put("SYSLOGTIMESTAMP", "[A-Za-z]{3}\\s+\\d{1,2}\\s+\\d{2}:\\d{2}:\\d{2}");
        BUILTIN.put("LOGLEVEL", "(?:TRACE|DEBUG|INFO|WARN|WARNING|ERROR|FATAL|CRITICAL)");
        BUILTIN.put("QS", "\"(?:\\\\.|[^\"])*\"");
        BUILTIN.put("MAC", "(?:[0-9A-Fa-f]{2}[:-]){5}[0-9A-Fa-f]{2}");
        BUILTIN.put("URIPATH", "(?:/[A-Za-z0-9$.+!*'(){},~:;=@#%_\\-]*)+");
        BUILTIN.put("URI", "\\S+");
    }

    private final PipelineNode node;
    private final String column;
    private final String pattern;
    private final boolean dropOnNoMatch;
    private final String tagOnFailure;
    private final Map<String, String> patterns = new LinkedHashMap<String, String>();

    private Pattern compiled;
    private final List<FieldBinding> bindings = new ArrayList<FieldBinding>();
    private OperatorContext context;

    private static final class FieldBinding {
        final String group;
        final String field;
        final String type;

        FieldBinding(String group, String field, String type) {
            this.group = group;
            this.field = field;
            this.type = type;
        }
    }

    public GrokOperator(PipelineNode node) {
        this.node = node;
        this.column = node.string("column");
        this.pattern = node.string("pattern");
        if (column == null || column.isEmpty()) {
            throw new IllegalArgumentException("grok 节点 " + node.getId() + " 缺少 column");
        }
        if (pattern == null || pattern.isEmpty()) {
            throw new IllegalArgumentException("grok 节点 " + node.getId() + " 缺少 pattern");
        }
        this.dropOnNoMatch = "drop".equalsIgnoreCase(node.string("onNoMatch", "null"));
        String tag = node.string("tagOnFailure", "");
        this.tagOnFailure = StringUtil.trimToEmpty(tag);
        Map<String, Object> custom = node.map("patterns");
        for (Map.Entry<String, Object> e : custom.entrySet()) {
            if (e.getKey() != null && e.getValue() != null) {
                patterns.put(e.getKey(), MapOperator.text(e.getValue()));
            }
        }
    }

    @Override
    public void open(OperatorContext context) {
        this.context = context;
        String regex = expand(pattern, new LinkedHashSet<String>());
        this.compiled = Pattern.compile(regex);
    }

    private String expand(String raw, Set<String> stack) {
        Matcher m = GROK_TOKEN.matcher(raw);
        StringBuffer sb = new StringBuffer();
        int index = 0;
        while (m.find()) {
            m.appendReplacement(sb, Matcher.quoteReplacement(""));
            String before = raw.substring(0, m.start());
            // appendReplacement 已经处理了前面的字面量，这里只需追加展开后的语法
            String syntax = m.group(1).trim();
            String field = m.group(2) == null ? "" : m.group(2).trim();
            String type = m.group(3) == null ? "" : m.group(3).trim();
            String sub = resolveSyntax(syntax, stack);
            if (field.isEmpty()) {
                sb.append("(?:").append(sub).append(")");
            } else {
                String group = "g" + index++;
                bindings.add(new FieldBinding(group, field, type));
                sb.append("(?<").append(group).append(">").append(sub).append(")");
            }
        }
        m.appendTail(sb);
        return sb.toString();
    }

    private String resolveSyntax(String syntax, Set<String> stack) {
        String raw;
        if (patterns.containsKey(syntax)) {
            raw = patterns.get(syntax);
        } else if (BUILTIN.containsKey(syntax)) {
            raw = BUILTIN.get(syntax);
        } else {
            throw new IllegalArgumentException("grok 节点 " + node.getId() + " 未知语法: " + syntax);
        }
        if (!raw.contains("%{")) {
            // 内置/自定义语法里可能是组合引用（如 IP -> IPV4|IPV6）：先展开引用标识符
            return expandSyntaxRefs(raw, syntax, stack);
        }
        if (!stack.add(syntax)) {
            throw new IllegalArgumentException("grok 模式循环引用: " + syntax);
        }
        try {
            return expand(raw, stack);
        } finally {
            stack.remove(syntax);
        }
    }

    /** 内置组合语法（如 IP -> (?:IPV4|IPV6)）里的裸语法名展开。 */
    private String expandSyntaxRefs(String raw, String self, Set<String> stack) {
        String result = raw;
        for (Map.Entry<String, String> e : BUILTIN.entrySet()) {
            String name = e.getKey();
            if (name.equals(self)) continue;
            if (!raw.contains(name)) continue;
            String sub = resolveSyntax(name, stack);
            result = result.replaceAll("\\b" + Pattern.quote(name) + "\\b", Matcher.quoteReplacement(sub));
        }
        return result;
    }

    @Override
    public void processElement(Record record, Output output) {
        Object value = record.row().get(column);
        Matcher matcher = compiled.matcher(value == null ? "" : String.valueOf(value));
        if (!matcher.find()) {
            context.count("no-match");
            if (dropOnNoMatch) {
                return;
            }
            Map<String, Object> row = new LinkedHashMap<String, Object>(record.row());
            for (FieldBinding b : bindings) {
                row.put(b.field, null);
            }
            tagFailure(row);
            output.collect(record.withRow(row));
            return;
        }
        Map<String, Object> row = new LinkedHashMap<String, Object>(record.row());
        for (FieldBinding b : bindings) {
            String raw;
            try {
                raw = matcher.group(b.group);
            } catch (IllegalArgumentException noGroup) {
                raw = null;
            }
            row.put(b.field, convert(raw, b.type));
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
            list.add("_grokparsefailure");
            row.put(tagOnFailure, list);
        } else if (existing == null || String.valueOf(existing).isEmpty()) {
            row.put(tagOnFailure, "_grokparsefailure");
        } else {
            row.put(tagOnFailure, existing + "," + "_grokparsefailure");
        }
    }

    private static Object convert(String raw, String type) {
        if (raw == null) return null;
        if (type == null || type.isEmpty()) return raw;
        String t = type.toLowerCase();
        try {
            switch (t) {
                case "int":
                case "integer":
                    return Long.valueOf(Long.parseLong(raw.trim()));
                case "float":
                case "double":
                    return Double.valueOf(Double.parseDouble(raw.trim()));
                case "number":
                    return raw.contains(".") ? (Object) Double.valueOf(Double.parseDouble(raw.trim()))
                            : (Object) Long.valueOf(Long.parseLong(raw.trim()));
                case "boolean":
                case "bool":
                    return Boolean.valueOf(raw.trim());
                default:
                    return raw;
            }
        } catch (NumberFormatException e) {
            return raw;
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
