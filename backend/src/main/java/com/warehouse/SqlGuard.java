package com.warehouse;

import java.util.Locale;
import java.util.Set;
import net.sf.jsqlparser.JSQLParserException;
import net.sf.jsqlparser.expression.*;
import net.sf.jsqlparser.expression.operators.arithmetic.Division;
import net.sf.jsqlparser.expression.operators.conditional.AndExpression;
import net.sf.jsqlparser.expression.operators.relational.*;
import net.sf.jsqlparser.parser.CCJSqlParserUtil;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.schema.Table;
import net.sf.jsqlparser.statement.select.AllColumns;
import net.sf.jsqlparser.statement.select.PlainSelect;

final class SqlGuard {
    private static final Set<String> FUNCTION_NAMES = Set.of("SUM","AVG","MIN","MAX","COUNT","NULLIF","DATE_TRUNC","CONVERT_TZ");
    private static final Set<Class<?>> BINARY_OPERATORS = Set.of(Division.class,AndExpression.class,EqualsTo.class,
        NotEqualsTo.class,GreaterThan.class,GreaterThanEquals.class,MinorThan.class,MinorThanEquals.class);

    private SqlGuard() {}

    static void verify(String sql,String database,String physical,Set<String> columns,int max) {
        try {
            var statements = CCJSqlParserUtil.parseStatements(sql).getStatements();
            if (statements.size() != 1 || !(statements.get(0) instanceof PlainSelect select)) throw denied();
            if (nonempty(select.getWithItemsList()) || nonempty(select.getJoins()) || nonempty(select.getIntoTables()) ||
                select.getIntoTempTable() != null || select.getForMode() != null || select.getForClause() != null ||
                select.getOffset() != null || select.getFetch() != null || select.getLimitBy() != null ||
                select.getQualify() != null || nonempty(select.getWindowDefinitions()) ||
                !(select.getFromItem() instanceof Table table) || table.getAlias() != null ||
                !unquote(table.getName()).equals(physical) || !unquote(table.getSchemaName()).equals(database) ||
                select.getLimit() == null || select.getLimit().getOffset() != null ||
                !(select.getLimit().getRowCount() instanceof LongValue count) || count.getValue() < 1 || count.getValue() > max) {
                throw denied();
            }
            select.getSelectItems().forEach(item -> expression(item.getExpression(),columns));
            if (select.getWhere() != null) expression(select.getWhere(),columns);
            if (select.getHaving() != null) expression(select.getHaving(),columns);
            if (select.getOrderByElements() != null) {
                select.getOrderByElements().forEach(item -> expression(item.getExpression(),columns));
            }
            if (select.getGroupBy() != null && select.getGroupBy().getGroupByExpressionList() != null) {
                for (Object item : select.getGroupBy().getGroupByExpressionList()) expression((Expression)item,columns);
            }
        } catch (JSQLParserException error) {
            throw Api.bad("无法解析编译后的 Doris 查询");
        }
    }

    private static void expression(Expression node,Set<String> columns) {
        if (node instanceof Column column) {
            if (column.getTable() != null || !columns.contains(unquote(column.getColumnName()))) throw denied();
        } else if (node instanceof Function function) {
            String name = function.getName().toUpperCase(Locale.ROOT);
            if (!FUNCTION_NAMES.contains(name) || function.getNamedParameters() != null ||
                function.getKeep() != null || nonempty(function.getOrderByElements())) throw denied();
            if (function.isAllColumns() && !name.equals("COUNT")) throw denied();
            if (function.getParameters() != null) {
                for (Expression arg : function.getParameters()) {
                    if (!(name.equals("COUNT") && arg instanceof AllColumns)) expression(arg,columns);
                }
            }
        } else if (node instanceof BinaryExpression binary && BINARY_OPERATORS.contains(node.getClass())) {
            expression(binary.getLeftExpression(),columns);
            expression(binary.getRightExpression(),columns);
        } else if (node instanceof InExpression in) {
            expression(in.getLeftExpression(),columns);
            expression(in.getRightExpression(),columns);
        } else if (node instanceof ExpressionList<?> list) {
            for (Expression element : list) expression(element,columns);
        } else if (node instanceof Parenthesis parenthesis) {
            expression(parenthesis.getExpression(),columns);
        } else if (node instanceof IsNullExpression predicate) {
            expression(predicate.getLeftExpression(),columns);
        } else if (!(node instanceof LongValue || node instanceof StringValue || node instanceof JdbcParameter)) {
            throw denied();
        }
    }

    private static boolean nonempty(java.util.Collection<?> values) { return values != null && !values.isEmpty(); }
    private static String unquote(String id) { return id == null ? "" : id.replace("`",""); }
    private static Api denied() { return Api.deny("SQL 语法树超出已授权的只读分析范围"); }
}
