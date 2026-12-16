package com.dataagent.warehouse

import org.apache.spark.sql.catalyst.analysis.{UnresolvedFunction, UnresolvedRelation}
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, UnresolvedWith}

import java.util.Locale

private[warehouse] object StepSql {
  private val nodes = Set("Project", "Filter", "Aggregate", "Join", "SubqueryAlias", "Distinct", "Sort",
    "GlobalLimit", "LocalLimit", "Offset", "RepartitionByExpression", "Window", "WithWindowDefinition",
    "Union", "Intersect", "Except", "OneRowRelation", "UnresolvedHaving", "UnresolvedInlineTable",
    "Repartition", "Deduplicate", "Pivot", "Unpivot", "LateralJoin", "Sample")

  private val functions = Set("count", "sum", "avg", "mean", "min", "max", "stddev", "variance", "stddev_pop",
    "var_pop", "percentile", "percentile_approx", "first", "last", "any_value", "approx_count_distinct",
    "collect_list", "collect_set", "corr", "covar_pop", "grouping", "grouping_id", "row_number", "rank",
    "dense_rank", "lag", "lead", "ntile", "first_value", "last_value", "cume_dist", "percent_rank",
    "abs", "round", "bround", "floor", "ceil", "ceiling", "sign", "sqrt", "pow", "power", "log", "ln",
    "log10", "exp", "pmod", "greatest", "least", "coalesce", "nullif", "nvl", "nvl2", "if", "ifnull",
    "isnull", "isnotnull", "nanvl", "isnan", "try_add", "try_multiply", "try_divide", "try_subtract",
    "length", "char_length", "concat", "concat_ws", "lower", "upper", "trim", "ltrim", "rtrim", "substring",
    "substr", "translate", "replace", "regexp_extract", "regexp_replace", "split", "instr", "locate", "left",
    "right", "lpad", "rpad", "reverse", "initcap", "format_number", "position", "overlay", "sha2", "md5", "xxhash64",
    "to_date", "to_timestamp", "try_to_timestamp", "date_trunc", "trunc", "date_format", "date_add", "date_sub",
    "add_months", "datediff", "months_between", "last_day", "day", "dayofmonth", "dayofweek", "dayofyear", "weekofyear",
    "year", "quarter", "month", "hour", "minute", "second", "make_date", "make_timestamp", "unix_timestamp",
    "timestamp_seconds", "timestamp_millis", "timestamp_micros", "unix_seconds", "unix_millis", "unix_micros",
    "from_unixtime", "to_utc_timestamp", "from_utc_timestamp", "struct", "named_struct", "array", "map",
    "element_at", "try_element_at", "size", "cardinality", "array_contains", "array_distinct", "sort_array",
    "to_json", "from_json", "get_json_object", "json_tuple", "explode", "explode_outer", "posexplode", "inline",
    "bit_count", "bit_and", "bit_or", "bit_xor", "count_if")

  def validate(sql: String, dependencies: Set[String]): Unit = {
    val seen = scala.collection.mutable.Set.empty[String]
    def visit(plan: LogicalPlan, local: Set[String]): Unit = plan match {
      case withCte: UnresolvedWith =>
        var visible = local
        withCte.cteRelations.foreach { case (alias, relation) =>
          val name = Manifest.alias(alias)
          Manifest.demand(!dependencies.contains(name) && !visible.contains(name), "CTE 名称遮蔽了数据源或其他 CTE")
          visit(relation, visible)
          visible += name
        }
        visit(withCte.child, visible)
      case table: UnresolvedRelation =>
        Manifest.demand(table.multipartIdentifier.size == 1 && !table.isStreaming, "SQL 只能读取已声明的依赖视图")
        val name = table.multipartIdentifier.head
        Manifest.demand(local.contains(name) || dependencies.contains(name), "SQL 引用了未声明的依赖视图")
        if (dependencies.contains(name)) seen += name
      case node =>
        Manifest.demand(nodes.contains(node.getClass.getSimpleName), "SQL 只支持注册视图上的 SELECT 查询")
        node.expressions.foreach(_.foreach {
          case function: UnresolvedFunction =>
            val names = function.nameParts
            Manifest.demand(names.size == 1 && functions.contains(names.head.toLowerCase(Locale.ROOT)), "SQL 调用了未开放的函数")
          case subquery: SubqueryExpression => visit(subquery.plan, local)
          case _ => ()
        })
        node.children.foreach(visit(_, local))
    }
    visit(CatalystSqlParser.parsePlan(sql), Set.empty)
    Manifest.demand(seen.nonEmpty, "步骤 SQL 必须读取至少一个已声明的依赖视图")
  }
}
