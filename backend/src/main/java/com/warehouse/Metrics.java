package com.warehouse;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
class Metrics {
    record Plan(long datasetId, int datasetVersion, long metricId, int metricVersion, String sql,
                List<Object> args, String notes, String range, String freshness, String unit) {}
    static final Set<String> AGGREGATIONS = Set.of("SUM","AVG","MIN","MAX","COUNT","COUNT_DISTINCT","RATIO");
    static final Set<String> GRAINS = Set.of("day","week","month","quarter","year");
    static final int ROW_LIMIT = 500;
    private final Registry registry;
    private final Json json;
    private final String database;

    Metrics(Registry registry, Json json, @Value("${warehouse.doris-database}") String database) {
        this.registry = registry;
        this.json = json;
        Json.identifier(database);
        this.database = database;
    }

    ObjectNode save(Long id, JsonNode body) {
        ObjectNode data = json.body(body);
        var dataset = registry.published(registry.need("DATASET",Json.number(data,"datasetId")));
        validate(data,dataset);
        return registry.save("METRIC",id,Json.must(data,"name",150),data,null);
    }

    ObjectNode publish(long id) {
        var metric = registry.need("METRIC",id);
        JsonNode data = json.read(metric.payload());
        var dataset = registry.published(registry.need("DATASET",Json.number(data,"datasetId")));
        validate(data,dataset);
        return registry.publish("METRIC",id);
    }

    private void validate(JsonNode data, JsonNode dataset) {
        Map<String,String> available = columns(dataset);
        String aggregation = Json.must(data,"aggregation",20);
        if (!AGGREGATIONS.contains(aggregation)) throw Api.bad("无效指标聚合方式");
        Json.must(data,"name",150);
        Json.must(data,"description",2000);
        String field = Json.id(data,"field");
        String type = column(available,field);
        if (Set.of("RATIO","SUM","AVG").contains(aggregation) && !numeric(type)) throw Api.bad("聚合字段必须为数值类型");
        if (aggregation.equals("RATIO") && !numeric(column(available,Json.id(data,"denominatorField")))) {
            throw Api.bad("比率分母必须为数值类型");
        }
        for (String dimension : Json.strings(data,"dimensions",40)) column(available,dimension);
        Json.strings(data,"synonyms",30);
        String time = data.path("timeField").asText("");
        if (!time.isBlank() && !temporal(column(available,time))) throw Api.bad("时间字段须为日期或时间戳");
        String grain = data.path("grain").asText("");
        if (!grain.isBlank() && (time.isBlank() || !GRAINS.contains(grain))) throw Api.bad("默认粒度无效");
        zone(data.path("timezone").asText("Asia/Shanghai"));
        applyFilters(data.path("filters"),available,new ArrayList<>(),new ArrayList<>());
    }

    ObjectNode metadata(Actor actor) {
        var result = json.map();
        var list = result.putArray("sources");
        for (var entry : registry.records().list("DATASET")) {
            if (list.size() >= 60) break;
            if (!registry.canRead(actor,entry.id())) continue;
            var published = registry.published(entry);
            ObjectNode source = list.addObject().put("id",entry.id()).put("name",entry.name()).put("dialect","DORIS");
            source.putArray("relations");
            var table = source.putArray("tables").addObject().put("id",entry.id()).put("schema",database).put("name",entry.name());
            table.set("columns",published.path("columns"));
        }
        return result;
    }

    ObjectNode knowledge(Actor actor) {
        var result = json.map();
        var list = result.putArray("metrics");
        for (var entry : registry.records().list("METRIC")) {
            if (list.size() >= 100) break;
            if (entry.publishedRevision() == null) continue;
            var spec = registry.published(entry);
            long dataset = spec.path("datasetId").asLong();
            if (!registry.canRead(actor,dataset)) continue;
            var item = list.addObject().put("id",entry.id()).put("source_id",dataset).put("name",spec.path("name").asText())
                .put("description",spec.path("description").asText()).put("unit",spec.path("unit").asText())
                .put("timezone",spec.path("timezone").asText("Asia/Shanghai"));
            if (GRAINS.contains(spec.path("grain").asText())) item.set("grain",spec.get("grain"));
            item.set("synonyms",spec.path("synonyms").isArray() ? spec.get("synonyms") : json.mapper.createArrayNode());
            item.set("dimensions",spec.path("dimensions").isArray() ? spec.get("dimensions") : json.mapper.createArrayNode());
            if (spec.hasNonNull("timeField") && !spec.get("timeField").asText().isBlank()) item.set("time_field",spec.get("timeField"));
        }
        return result;
    }

    Plan compile(Actor actor, JsonNode query) {
        if (query.hasNonNull("sql")) throw Api.deny("只接受已发布指标的结构化查询");
        long datasetId = objectId(query,"source_id");
        long metricId = objectId(query,"metric_id");
        if (!registry.canRead(actor,datasetId)) throw Api.deny("当前用户没有此数据集的查询权限");
        var metric = registry.published(registry.need("METRIC",metricId));
        if (metric.path("datasetId").asLong() != datasetId) throw Api.deny("指标与数据集不匹配");
        var dataset = registry.published(registry.need("DATASET",datasetId));
        validate(metric,dataset);
        return compile(metric,dataset,query);
    }

    static long objectId(JsonNode body, String name) {
        String id = body.path(name).asText("");
        if (!id.matches("[1-9][0-9]{0,18}")) throw Api.bad("无效编号：" + name);
        try { return Long.parseLong(id); } catch (NumberFormatException error) { throw Api.bad("编号超出范围"); }
    }

    Plan compile(JsonNode metric, JsonNode dataset, JsonNode query) {
        var columns = columns(dataset);
        var dimensions = Json.strings(query,"dimensions",8);
        if (!Json.strings(metric,"dimensions",40).containsAll(dimensions) || Set.copyOf(dimensions).size() != dimensions.size()) {
            throw Api.deny("包含此指标不允许的维度");
        }
        List<String> groups = new ArrayList<>();
        List<String> selects = new ArrayList<>();
        String time = metric.path("timeField").asText("");
        ZoneId businessZone = zone(metric.path("timezone").asText("Asia/Shanghai"));
        boolean timestamp = !time.isBlank() && !column(columns,time).equalsIgnoreCase("DATE");
        String grain = query.path("grain").isTextual() ? query.path("grain").asText() : metric.path("grain").asText("");
        if (!grain.isBlank()) {
            if (time.isBlank() || !GRAINS.contains(grain)) throw Api.bad("无效的时间粒度");
            String dated = timestamp && !Set.of("UTC","Z","+00:00").contains(businessZone.getId())
                ? "CONVERT_TZ(" + quote(time) + ", '+00:00', '" + businessZone.getId() + "')" : quote(time);
            String expression = "DATE_TRUNC(" + dated + ", '" + grain + "')";
            groups.add(expression);
            selects.add(expression + " AS `stat_period`");
        }
        for (String dimension : dimensions) {
            if (Set.of("stat_period","metric_value").contains(dimension)) throw Api.bad("维度名称与保留输出列冲突");
            groups.add(quote(dimension));
            selects.add(quote(dimension));
        }
        String field = quote(Json.id(metric,"field"));
        String operation = Json.must(metric,"aggregation",20);
        String aggregate = switch (operation) {
            case "COUNT_DISTINCT" -> "COUNT(DISTINCT " + field + ")";
            case "RATIO" -> "SUM(" + field + ") / NULLIF(SUM(" + quote(Json.id(metric,"denominatorField")) + "), 0)";
            case "SUM","AVG","MIN","MAX","COUNT" -> operation + "(" + field + ")";
            default -> throw Api.bad("指标聚合方式无效");
        };
        selects.add(aggregate + " AS `metric_value`");

        List<Object> args = new ArrayList<>();
        List<String> where = new ArrayList<>();
        String range = "截至数据版本覆盖范围";
        if (query.hasNonNull("date_from") || query.hasNonNull("date_to")) {
            if (time.isBlank()) throw Api.bad("该指标未配置时间字段");
            LocalDate lower;
            LocalDate upper;
            try {
                lower = LocalDate.parse(query.path("date_from").asText());
                upper = LocalDate.parse(query.path("date_to").asText());
            } catch (java.time.format.DateTimeParseException error) { throw Api.bad("时间必须包含有效的开始日期和结束日期"); }
            if (!lower.isBefore(upper) || lower.plusYears(20).isBefore(upper)) throw Api.bad("时间范围无效");
            where.add(quote(time) + " >= ?");
            where.add(quote(time) + " < ?");
            args.add(timestamp ? utcStart(lower,businessZone) : lower.toString());
            args.add(timestamp ? utcStart(upper,businessZone) : upper.toString());
            range = lower + "（含）至 " + upper + "（不含），" + businessZone;
        }
        applyFilters(metric.path("filters"),columns,where,args);
        Map<String,String> allowedFilters = new HashMap<>();
        for (String dimension : Json.strings(metric,"dimensions",40)) allowedFilters.put(dimension,column(columns,dimension));
        if (!time.isBlank()) allowedFilters.put(time,column(columns,time));
        applyFilters(query.path("filters"),allowedFilters,where,args);
        String physical = Json.id(dataset,"physicalTable");
        StringBuilder sql = new StringBuilder("SELECT ").append(String.join(", ",selects))
            .append(" FROM ").append(quote(database)).append('.').append(quote(physical));
        if (!where.isEmpty()) sql.append(" WHERE ").append(String.join(" AND ",where));
        if (groups.isEmpty()) sql.append(" HAVING COUNT(*) > 0");
        else sql.append(" GROUP BY ").append(String.join(", ",groups))
            .append(" ORDER BY ").append(String.join(", ",groups));
        sql.append(" LIMIT ").append(ROW_LIMIT + 1);
        SqlGuard.verify(sql.toString(),database,physical,columns.keySet(),ROW_LIMIT + 1);
        String notes = metric.path("description").asText();
        if (operation.equals("RATIO")) notes += "。按所选粒度分别累加分子与分母后相除，分母为零返回空值";
        return new Plan(dataset.path("id").asLong(),dataset.path("revision").asInt(),metric.path("id").asLong(),
            metric.path("revision").asInt(),sql.toString(),List.copyOf(args),notes,range,
            dataset.path("sourceCutoff").asText(),metric.path("unit").asText());
    }

    private String utcStart(LocalDate day,ZoneId businessZone) {
        return day.atStartOfDay(businessZone).withZoneSameInstant(java.time.ZoneOffset.UTC)
            .format(java.time.format.DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss"));
    }

    private void applyFilters(JsonNode filters, Map<String,String> columns, List<String> where, List<Object> args) {
        if (filters.isMissingNode() || filters.isNull()) return;
        if (!filters.isArray() || filters.size() > 20) throw Api.bad("过滤条件格式无效");
        for (JsonNode filter : filters) {
            String field = Json.id(filter,"field");
            String type = column(columns,field);
            String operation = Json.must(filter,"operator",12);
            JsonNode value = filter.path("value");
            String op = switch (operation) {
                case "EQ","=" -> "=";
                case "NE","!=" -> "!=";
                case "GT",">" -> ">";
                case "GTE",">=" -> ">=";
                case "LT","<" -> "<";
                case "LTE","<=" -> "<=";
                case "IN","NOT_IN","IS_NULL","IS_NOT_NULL" -> operation.replace('_',' ');
                default -> throw Api.bad("不支持的过滤运算符");
            };
            if (op.equals("IS NULL") || op.equals("IS NOT NULL")) {
                where.add(quote(field) + " " + op);
            } else if (op.equals("IN") || op.equals("NOT IN")) {
                if (!value.isArray() || value.isEmpty() || value.size() > 50) throw Api.bad("IN 的值必须是非空数组");
                where.add(quote(field) + " " + op + " (" + String.join(",",java.util.Collections.nCopies(value.size(),"?")) + ")");
                for (JsonNode item : value) args.add(bind(type,item));
            } else {
                where.add(quote(field) + " " + op + " ?");
                args.add(bind(type,value));
            }
        }
    }

    private Object bind(String type, JsonNode value) {
        if (numeric(type) && value.isNumber()) return value.decimalValue();
        if (type.toUpperCase(java.util.Locale.ROOT).startsWith("BOOLEAN") && value.isBoolean()) return value.booleanValue();
        if (!numeric(type) && value.isTextual() && value.textValue().length() <= 500) return value.textValue();
        throw Api.bad("过滤值与字段类型不匹配");
    }

    Plan benchmark(Plan metric, JsonNode dataset, String input) {
        var reference = ReferenceQuery.compile(input,database,Json.id(dataset,"physicalTable"),columns(dataset).keySet());
        return new Plan(metric.datasetId(),metric.datasetVersion(),metric.metricId(),metric.metricVersion(),reference.sql(),
            reference.arguments(),"管理员基准查询",metric.range(),metric.freshness(),metric.unit());
    }

    private Map<String,String> columns(JsonNode dataset) {
        Map<String,String> map = new LinkedHashMap<>();
        dataset.path("columns").forEach(column -> map.put(column.path("name").asText(),column.path("type").asText()));
        return map;
    }
    private String column(Map<String,String> columns, String field) {
        Json.identifier(field);
        String type = columns.get(field);
        if (type == null) throw Api.deny("字段未在当前已发布定义中授权：" + field);
        return type;
    }
    private boolean numeric(String type) {
        return type.toUpperCase(java.util.Locale.ROOT).matches("(TINYINT|SMALLINT|INT|INTEGER|BIGINT|LARGEINT|LONG|SHORT|BYTE|FLOAT|DOUBLE|DECIMAL[0-9]*)(\\(.*\\))?");
    }
    private boolean temporal(String type) {
        return type.toUpperCase(java.util.Locale.ROOT).matches("(DATE|DATETIME|TIMESTAMP)[0-9]*(\\(.*\\))?");
    }
    private ZoneId zone(String zone) {
        try { return ZoneId.of(zone); } catch (java.time.DateTimeException error) { throw Api.bad("指标时区无效"); }
    }
    private String quote(String id) { Json.identifier(id); return "`" + id + "`"; }
}
