package com.zifang.z.etl.core.spi;

import java.util.Locale;

/**
 * binlog 端点（MySQL / MariaDB 连接信息）。
 *
 * <p>口令只进连接器，不出日志/异常/toString。
 */
public final class BinlogEndpoint {

    private final String host;
    private final int port;
    private final String schema;
    private final String username;
    private final String password;

    public BinlogEndpoint(String host, int port, String schema, String username, String password) {
        this.host = host;
        this.port = port;
        this.schema = schema;
        this.username = username;
        this.password = password;
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    public String getSchema() {
        return schema;
    }

    public String getUsername() {
        return username;
    }

    public String getPassword() {
        return password;
    }

    /**
     * 从 JDBC URL 解析端点（支持 {@code jdbc:mysql://} 与 {@code jdbc:mariadb://}）。
     * 默认端口 3306；schema 可空。
     */
    public static BinlogEndpoint parseJdbcUrl(String url, String username, String password) {
        if (url == null) {
            throw new IllegalArgumentException("JDBC URL 为空，无法解析 binlog 端点");
        }
        String trimmed = url.trim();
        String lower = trimmed.toLowerCase(Locale.ROOT);
        String rest;
        if (lower.startsWith("jdbc:mysql://")) {
            rest = trimmed.substring("jdbc:mysql://".length());
        } else if (lower.startsWith("jdbc:mariadb://")) {
            rest = trimmed.substring("jdbc:mariadb://".length());
        } else {
            throw new IllegalArgumentException("仅支持 jdbc:mysql:// 或 jdbc:mariadb:// 作为 CDC 数据源");
        }
        if (rest.isEmpty()) {
            throw new IllegalArgumentException("JDBC URL 缺少主机");
        }
        int q = rest.indexOf('?');
        if (q >= 0) {
            rest = rest.substring(0, q);
        }
        String hostPort;
        String schema = null;
        int slash = rest.indexOf('/');
        if (slash >= 0) {
            hostPort = rest.substring(0, slash);
            String tail = rest.substring(slash + 1);
            int semi = tail.indexOf(';');
            if (semi >= 0) {
                tail = tail.substring(0, semi);
            }
            if (!tail.isEmpty()) {
                schema = tail;
            }
        } else {
            hostPort = rest;
        }
        if (hostPort.isEmpty()) {
            throw new IllegalArgumentException("JDBC URL 缺少主机");
        }
        String host;
        int port = 3306;
        if (hostPort.startsWith("[")) {
            int close = hostPort.indexOf(']');
            if (close < 0) {
                throw new IllegalArgumentException("JDBC URL 主机格式非法");
            }
            host = hostPort.substring(1, close);
            if (hostPort.length() > close + 1 && hostPort.charAt(close + 1) == ':') {
                port = parsePort(hostPort.substring(close + 2));
            }
        } else {
            int colon = hostPort.lastIndexOf(':');
            if (colon >= 0) {
                host = hostPort.substring(0, colon);
                port = parsePort(hostPort.substring(colon + 1));
            } else {
                host = hostPort;
            }
        }
        if (host.isEmpty()) {
            throw new IllegalArgumentException("JDBC URL 缺少主机");
        }
        return new BinlogEndpoint(host, port, schema, username, password);
    }

    private static int parsePort(String text) {
        try {
            int port = Integer.parseInt(text.trim());
            if (port <= 0 || port > 65535) {
                throw new IllegalArgumentException("JDBC URL 端口越界");
            }
            return port;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("JDBC URL 端口非法");
        }
    }

    @Override
    public String toString() {
        return "BinlogEndpoint{host=" + host + ", port=" + port + ", schema=" + schema
                + ", username=" + username + ", password=******}";
    }
}
