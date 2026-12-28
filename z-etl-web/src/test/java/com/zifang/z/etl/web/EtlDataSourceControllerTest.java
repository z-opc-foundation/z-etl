package com.zifang.z.etl.web;

import com.zifang.z.etl.core.engine.DataSourceDef;
import com.zifang.z.etl.web.api.EtlDataSourceController;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 数据源登记 REST 面（web 层）验收：登记 / 列表掩码 / 测试连接（留空密码取库存真值）/ 删除。
 *
 * <p>跑在本地 H2 上，不连生产库。
 *
 * @author zifang
 */
class EtlDataSourceControllerTest {

    private EtlDataSourceController controller;

    @BeforeEach
    void setUp() throws Exception {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:datasource-web-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
        ds.setUser("sa");
        ds.setPassword("");
        controller = new EtlDataSourceController((DataSource) ds);
    }

    private static DataSourceDef def(String name, String url, String password) {
        DataSourceDef def = new DataSourceDef();
        def.setName(name);
        def.setType("jdbc");
        def.setUrl(url);
        def.setUsername("sa");
        def.setPassword(password);
        def.setDescription("测试");
        return def;
    }

    @Test
    @DisplayName("登记 → 列表掩码（密码不出网）→ 测试连接 → 删除")
    void saveListTestDelete() {
        String h2Url = "jdbc:h2:mem:datasource-target-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1";
        Map<String, Object> saved = controller.save(def("web-ds", h2Url, "sa-secret"));
        assertEquals("web-ds", saved.get("name"));

        List<Map<String, Object>> list = (List<Map<String, Object>>) controller.list().get("datasources");
        assertEquals(1, list.size());
        assertEquals("********", list.get(0).get("password"), "密码掩码不出网");

        Map<String, Object> test = controller.test(def("web-ds", h2Url, ""));
        assertEquals(Boolean.TRUE, test.get("ok"), "留空密码用库存真值握手");
        assertNotNull(test.get("message"));

        Map<String, Object> removed = controller.delete("web-ds");
        assertEquals(Boolean.TRUE, removed.get("removed"));
        assertEquals(0, ((List<?>) controller.list().get("datasources")).size());
    }

    @Test
    @DisplayName("测试连接：坏 url 报 ok=false + 错误摘要")
    void testBadConnection() {
        Map<String, Object> test = controller.test(def("bad-ds",
                "jdbc:h2:mem:x;NON_EXISTENT_SETTING=1", ""));
        assertEquals(Boolean.FALSE, test.get("ok"));
        assertTrue(!String.valueOf(test.get("message")).isEmpty());
    }

    @Test
    @DisplayName("复制数据源：保留连接与密码，新名字重名或原数据源不存在时报错")
    void copyKeepsConnectionAndPassword() {
        String h2Url = "jdbc:h2:mem:datasource-copy-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1";
        controller.save(def("web-src", h2Url, "copy-secret"));

        Map<String, Object> copyRequest = new java.util.LinkedHashMap<String, Object>();
        copyRequest.put("from", "web-src");
        copyRequest.put("to", "web-copy");
        copyRequest.put("extra", "{\"displayName\":\"副本\"}");
        Map<String, Object> copied = controller.copy(copyRequest);
        assertEquals("web-copy", copied.get("name"));
        assertEquals(Boolean.TRUE, copied.get("copied"));
        Map<String, Object> test = controller.test(def("web-copy", h2Url, ""));
        assertEquals(Boolean.TRUE, test.get("ok"), "副本保留原密码可握手");

        try {
            controller.copy(pair("from", "web-src", "to", "web-copy"));
            throw new AssertionError("重名复制应当报错");
        } catch (IllegalArgumentException expected) {
            assertTrue(String.valueOf(expected.getMessage()).contains("已存在"));
        }
        try {
            controller.copy(pair("from", "missing", "to", "web-copy-2"));
            throw new AssertionError("源不存在应当报错");
        } catch (IllegalArgumentException expected) {
            assertTrue(String.valueOf(expected.getMessage()).contains("不存在"));
        }
    }

    private static Map<String, Object> pair(String k1, Object v1, String k2, Object v2) {
        Map<String, Object> map = new java.util.LinkedHashMap<String, Object>();
        map.put(k1, v1);
        map.put(k2, v2);
        return map;
    }

    @Test
    @DisplayName("缺数据源名 ⇒ 明确报错，不静默")
    void requiresName() {
        try {
            controller.save(def("", "jdbc:h2:mem:x", ""));
            throw new AssertionError("缺名应当报错");
        } catch (IllegalArgumentException expected) {
            assertFalse(String.valueOf(expected.getMessage()).isEmpty());
        }
    }
}
