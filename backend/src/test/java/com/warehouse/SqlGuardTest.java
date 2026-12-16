package com.warehouse;

import static org.junit.jupiter.api.Assertions.*;
import java.util.Set;
import org.junit.jupiter.api.Test;

class SqlGuardTest {
    private final Set<String> columns = Set.of("site","event_date","units");

    @Test void validatesAggregateAndTypeBoundPredicates() {
        ok("SELECT `site`, SUM(`units`) AS metric_value FROM `warehouse`.`fixture` WHERE `event_date` >= ? AND `site` IN (?,?) GROUP BY `site` ORDER BY `site` LIMIT 501");
        ok("SELECT COUNT(DISTINCT `units`) AS metric_value FROM warehouse.fixture HAVING COUNT(*) > 0 LIMIT 1");
        ok("SELECT SUM(`units`) / NULLIF(SUM(`units`),0) FROM warehouse.fixture LIMIT 501");
        ok("SELECT DATE_TRUNC(CONVERT_TZ(`event_date`, '+00:00', 'Asia/Shanghai'), 'day') FROM warehouse.fixture LIMIT 3");
    }

    @Test void rejectsUnsupportedStructuresAndObjects() {
        for (String sql : Set.of(
            "SELECT units FROM warehouse.fixture LIMIT 1; SELECT units FROM warehouse.fixture LIMIT 1",
            "WITH x AS (SELECT units FROM warehouse.fixture) SELECT units FROM x LIMIT 1",
            "SELECT units FROM warehouse.fixture WHERE units IN (SELECT units FROM warehouse.other) LIMIT 1",
            "SELECT units FROM warehouse.other LIMIT 1",
            "SELECT forbidden FROM warehouse.fixture LIMIT 1",
            "SELECT CURRENT_USER() FROM warehouse.fixture LIMIT 1",
            "SELECT units FROM warehouse.fixture LIMIT 1 FOR UPDATE",
            "DELETE FROM warehouse.fixture",
            "SELECT * FROM warehouse.fixture LIMIT 1",
            "SELECT units FROM warehouse.fixture LIMIT 999")) {
            assertThrows(Api.class,() -> ok(sql),sql);
        }
    }

    @Test void protectsSpreadsheetExport() {
        assertEquals("\"'=SUM(A1,A2)\"",Conversations.csvCell("=SUM(A1,A2)",true));
        assertEquals("\"' \t+1\"",Conversations.csvCell(" \t+1",true));
        assertEquals("\"-2.5\"",Conversations.csvCell("-2.5",false));
        assertEquals("\"中文,\"\"引号\"\"\"",Conversations.csvCell("中文,\"引号\"",true));
    }

    private void ok(String sql) { SqlGuard.verify(sql,"warehouse","fixture",columns,501); }
}
