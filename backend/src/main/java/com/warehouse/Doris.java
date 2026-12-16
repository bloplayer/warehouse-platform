package com.warehouse;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.math.BigDecimal;
import java.sql.*;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
class Doris {
    static final class Control {
        final Instant deadline;
        final AtomicBoolean cancelled = new AtomicBoolean();
        final AtomicReference<Statement> statement = new AtomicReference<>();
        Control(Instant deadline) { this.deadline = deadline; }
        void check() throws InterruptedException {
            if (cancelled.get() || Thread.currentThread().isInterrupted()) throw new InterruptedException();
            if (!Instant.now().isBefore(deadline)) throw new Api(org.springframework.http.HttpStatus.GATEWAY_TIMEOUT,"TIMEOUT","查询超时");
        }
        void stop() {
            cancelled.set(true);
            Statement current = statement.get();
            if (current != null) try { current.cancel(); } catch (SQLException ignored) {}
        }
    }

    private final Json json;
    private final String url;
    private final String username;
    private final String password;
    private final Semaphore queries = new Semaphore(4);

    Doris(Json json,@Value("${warehouse.doris-url}") String url,@Value("${warehouse.doris-user}") String username,
          @Value("${warehouse.doris-password}") String password) {
        this.json = json;
        this.url = url;
        this.username = username;
        this.password = password;
    }

    ObjectNode execute(Metrics.Plan plan, Control control) throws InterruptedException {
        control.check();
        if (!queries.tryAcquire()) return error("QUERY_ERROR","QUERY_BUSY","在线查询并发已满，请稍后重试");
        try (Connection connection = DriverManager.getConnection(url,username,password)) {
            control.check();
            try (Statement setup = connection.createStatement()) {
                setup.setQueryTimeout(5);
                setup.execute("SET query_timeout = 8");
                setup.execute("SET time_zone = '+00:00'");
            }
            connection.setReadOnly(true);
            try (PreparedStatement statement = connection.prepareStatement(plan.sql())) {
                control.statement.set(statement);
                control.check();
                long millis = Duration.between(Instant.now(),control.deadline).toMillis();
                statement.setQueryTimeout((int) Math.min(8, Math.max(1,(millis + 999) / 1000)));
                statement.setMaxRows(Metrics.ROW_LIMIT + 1);
                for (int i = 0; i < plan.args().size(); i++) statement.setObject(i + 1,plan.args().get(i));
                try (ResultSet result = statement.executeQuery()) { return read(plan,result,control); }
            }
        } catch (SQLException error) {
            control.check();
            String state = error.getSQLState();
            if (error instanceof SQLTimeoutException || error.getErrorCode() == 3024 || "HYT00".equals(state) ||
                (error.getMessage() != null && error.getMessage().toLowerCase(java.util.Locale.ROOT).contains("timeout"))) {
                return error("TIMEOUT","QUERY_TIMEOUT","Doris 查询超时");
            }
            if (error.getErrorCode() == 1044 || error.getErrorCode() == 1045 || error.getErrorCode() == 1142) {
                return error("DENIED","DORIS_DENIED","Doris 只读账号拒绝查询");
            }
            return error("QUERY_ERROR","DORIS_QUERY_FAILED","Doris 查询失败，请检查数据集版本、字段或执行日志");
        } finally {
            control.statement.set(null);
            queries.release();
        }
    }

    private ObjectNode read(Metrics.Plan plan, ResultSet result, Control control) throws SQLException, InterruptedException {
        var object = json.map();
        var columns = object.putArray("columns");
        var rows = object.putArray("rows");
        ResultSetMetaData metadata = result.getMetaData();
        int count = metadata.getColumnCount();
        for (int i = 1; i <= count; i++) columns.addObject().put("name",metadata.getColumnLabel(i)).put("type",metadata.getColumnTypeName(i));
        int bytes = 0;
        boolean truncated = false;
        while (result.next()) {
            control.check();
            if (rows.size() == Metrics.ROW_LIMIT) { truncated = true; break; }
            ArrayNode row = json.mapper.createArrayNode();
            for (int i = 1; i <= count; i++) {
                Object value = result.getObject(i);
                if (value == null) row.addNull();
                else if (value instanceof BigDecimal decimal) row.add(decimal);
                else if (value instanceof java.math.BigInteger integer) row.add(integer);
                else if (value instanceof Number number) {
                    if (number instanceof Double || number instanceof Float) row.add(number.doubleValue());
                    else row.add(number.longValue());
                }
                else if (value instanceof Boolean flag) row.add(flag);
                else {
                    String text = result.getString(i);
                    if (text.length() > 4000) {
                        truncated = true;
                        text = text.substring(0,4000);
                    }
                    row.add(text);
                }
            }
            bytes += json.write(row).getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
            if (bytes > 750000) { truncated = true; break; }
            rows.add(row);
        }
        object.put("status",rows.isEmpty() && !truncated ? "NO_DATA" : "SUCCESS")
            .put("row_count",rows.size()).put("truncated",truncated).put("sql",plan.sql())
            .put("time_range",plan.range()).put("freshness",plan.freshness())
            .put("dataset_id",plan.datasetId()).put("dataset_version",plan.datasetVersion())
            .put("metric_id",plan.metricId()).put("metric_version",plan.metricVersion());
        object.putArray("metric_notes").add(plan.notes() + (plan.unit().isBlank() ? "" : "。单位：" + plan.unit()));
        if (!plan.freshness().isBlank()) object.put("updated_at",plan.freshness());
        return object;
    }

    ObjectNode error(String status, String code, String message) {
        ObjectNode response = json.map().put("status",status).put("error_code",code).put("error",message).put("row_count",0);
        response.putArray("columns");
        response.putArray("rows");
        return response;
    }
}
