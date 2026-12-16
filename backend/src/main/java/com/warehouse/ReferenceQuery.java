package com.warehouse;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import net.sf.jsqlparser.JSQLParserException;
import net.sf.jsqlparser.expression.*;
import net.sf.jsqlparser.expression.operators.conditional.AndExpression;
import net.sf.jsqlparser.parser.CCJSqlParserUtil;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.schema.Table;
import net.sf.jsqlparser.statement.select.PlainSelect;

/** Independent administrator benchmark against one published snapshot. */
final class ReferenceQuery {
    record Statement(String sql, List<Object> arguments) {}
    private static final Set<String> AGGREGATES = Set.of("SUM","AVG","MIN","MAX","COUNT");
    private static final Set<String> COMPARISONS = Set.of("=","<>","!=",">",">=","<","<=");
    private ReferenceQuery() {}

    static Statement compile(String input, String database, String physical, Set<String> columns) {
        if (input == null || input.length() > 4000) throw invalid();
        Json.identifier(database);
        Json.identifier(physical);
        try {
            var statements = CCJSqlParserUtil.parseStatements(input).getStatements();
            if (statements.size() != 1 || !(statements.get(0) instanceof PlainSelect select)
                || !(select.getFromItem() instanceof Table table) || !"dataset".equals(table.toString())) throw invalid();
            var items = select.getSelectItems();
            if (items.isEmpty() || items.size() > 30) throw invalid();
            var fields = new ArrayList<String>();
            for (var item : items) {
                if (item.getAlias() != null) throw invalid();
                fields.add(projection(item.getExpression(),columns));
            }
            // Compare against the supported clause sequence before compiling an entirely new statement.
            var source = new StringBuilder("SELECT ").append(String.join(", ",items.stream().map(Object::toString).toList())).append(" FROM dataset");
            var sql = new StringBuilder("SELECT ").append(String.join(", ",fields)).append(" FROM `").append(database).append("`.`").append(physical).append("`");
            var values = new ArrayList<Object>();
            if (select.getWhere() != null) {
                source.append(" WHERE ").append(select.getWhere());
                sql.append(" WHERE ").append(predicate(select.getWhere(),columns,values));
            }
            if (select.getGroupBy() != null) {
                var groups = select.getGroupBy().getGroupByExpressionList();
                if (groups == null || groups.isEmpty()) throw invalid();
                var keys = new ArrayList<String>();
                var originals = new ArrayList<String>();
                for (Object group : groups) {
                    if (!(group instanceof Column column)) throw invalid();
                    keys.add(field(column,columns));
                    originals.add(column.toString());
                }
                source.append(" GROUP BY ").append(String.join(", ",originals));
                sql.append(" GROUP BY ").append(String.join(", ",keys)).append(" ORDER BY ").append(String.join(", ",keys));
            }
            if (!source.toString().equals(select.toString())) throw invalid();
            sql.append(" LIMIT ").append(Metrics.ROW_LIMIT + 1);
            SqlGuard.verify(sql.toString(),database,physical,columns,Metrics.ROW_LIMIT + 1);
            return new Statement(sql.toString(),List.copyOf(values));
        } catch (JSQLParserException error) { throw invalid(); }
    }

    private static String projection(Expression node, Set<String> columns) {
        if (node instanceof Column column) return field(column,columns);
        if (!(node instanceof Function fn)) throw invalid();
        String name = fn.getName().toUpperCase(java.util.Locale.ROOT);
        if (!AGGREGATES.contains(name) || fn.getParameters() == null || fn.getParameters().size() != 1
            || !(fn.getParameters().get(0) instanceof Column column)) throw invalid();
        String modifier = fn.isDistinct() ? "DISTINCT " : "";
        if (fn.isDistinct() && !name.equals("COUNT")) throw invalid();
        if (!fn.toString().equalsIgnoreCase(name + "(" + modifier + column + ")")) throw invalid();
        return name + "(" + modifier + field(column,columns) + ")";
    }

    private static String predicate(Expression node, Set<String> columns, List<Object> values) {
        if (node instanceof AndExpression conjunction) {
            return predicate(conjunction.getLeftExpression(),columns,values) + " AND " + predicate(conjunction.getRightExpression(),columns,values);
        }
        if (!(node instanceof BinaryExpression comparison) || !COMPARISONS.contains(comparison.getStringExpression())
            || !(comparison.getLeftExpression() instanceof Column column)) throw invalid();
        Expression literal = comparison.getRightExpression();
        if (literal instanceof StringValue string && string.getValue().length() <= 500) values.add(string.getValue());
        else if (literal instanceof LongValue number) values.add(number.getValue());
        else if (literal instanceof DoubleValue number) values.add(new java.math.BigDecimal(number.toString()));
        else throw invalid();
        return field(column,columns) + " " + comparison.getStringExpression() + " ?";
    }

    private static String field(Column column, Set<String> columns) {
        String field = column.getColumnName();
        if (column.getTable() != null || !columns.contains(field)) throw invalid();
        Json.identifier(field);
        return "`" + field + "`";
    }
    private static Api invalid() { return Api.bad("基准 SQL 仅支持从 dataset 读取已发布字段、普通聚合、条件比较及字段分组"); }
}
