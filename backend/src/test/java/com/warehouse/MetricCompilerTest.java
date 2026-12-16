package com.warehouse;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class MetricCompilerTest {
    private final Json json = new Json(new ObjectMapper());
    private final Metrics compiler = new Metrics(null,json,"warehouse");

    @Test void businessDatesTranslateToLeftClosedUtcRange() {
        var metric = json.read("""
            {"id":9,"revision":2,"name":"合计","description":"按采集数求和","field":"amount","aggregation":"SUM",
             "dimensions":["region"],"timeField":"observed_at","timezone":"Asia/Shanghai","grain":"day","unit":"件"}
            """);
        var dataset = json.read("""
            {"id":7,"revision":3,"physicalTable":"ads_observations","sourceCutoff":"2025-07-01T00:00:00Z",
             "columns":[{"name":"region","type":"STRING"},{"name":"amount","type":"DECIMAL(12,2)"},{"name":"observed_at","type":"TIMESTAMP"}]}
            """);
        var query = json.read("""
            {"date_from":"2025-06-01","date_to":"2025-07-01","dimensions":["region"],"filters":[{"field":"region","operator":"=","value":"甲"}]}
            """);
        var plan = compiler.compile(metric,dataset,query);
        assertEquals(java.util.List.of("2025-05-31 16:00:00","2025-06-30 16:00:00","甲"),plan.args());
        assertTrue(plan.sql().contains("CONVERT_TZ"));
        assertTrue(plan.sql().contains(" >= ? AND "));
        assertTrue(plan.sql().contains(" < ?"));
        assertFalse(plan.sql().contains("甲"));
        assertEquals(3,plan.datasetVersion());
        assertEquals(2,plan.metricVersion());
    }

    @Test void benchmarkComparesNumericValuesWithoutChangingRowOrderOrTypes() {
        assertTrue(ManagementEndpoints.matchingValues(json.read("[[20,6.50,null]]"),json.read("[[20.00,6.5,null]]")));
        assertFalse(ManagementEndpoints.matchingValues(json.read("[[\"20\"]]"),json.read("[[20]]")));
        assertFalse(ManagementEndpoints.matchingValues(json.read("[[1],[2]]"),json.read("[[2],[1]]")));
    }

    @Test void benchmarkIsBoundToPublishedSnapshotAndUsesBoundLiterals() {
        var fields = java.util.Set.of("code","value");
        var ref = ReferenceQuery.compile("SELECT code, SUM(value) FROM dataset WHERE code = '甲' GROUP BY code",
            "warehouse","published_x",fields);
        assertTrue(ref.sql().contains("FROM `warehouse`.`published_x` WHERE `code` = ?"));
        assertEquals(java.util.List.of("甲"),ref.arguments());
        assertThrows(Api.class,() -> ReferenceQuery.compile("SELECT SUM(other) FROM dataset","warehouse","published_x",fields));
        assertThrows(Api.class,() -> ReferenceQuery.compile("SELECT SUM(value) FROM other","warehouse","published_x",fields));
    }
}
