//! SQL authoring: a `type: sql` transformation is rewritten into the
//! equivalent declarative steps before the pipeline is validated, so a SQL
//! pipeline and its YAML twin compile to the same IR.
//!
//! ```yaml
//! - type: sql
//!   query: >
//!     SELECT department, count(*) AS employees, avg(salary) AS average_salary
//!     FROM input WHERE active = true
//!     GROUP BY department HAVING count(*) > 1 ORDER BY department
//! ```
//!
//! Supported: `SELECT` of columns and expressions (including `CASE`),
//! `WHERE`, `GROUP BY` with `count`, `sum`, `avg`, `min` and `max`, `HAVING`,
//! `ORDER BY`, and equi `JOIN`s against `tables:` declared beside the query.
//! Anything else is refused with `PLAT-SQL-001` and says which clause.

use platform_core::Diagnostic;
use serde_json::{Map, Value, json};
use sqlparser::ast::{
    Distinct, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, Ident,
    JoinConstraint, JoinOperator, LimitClause, OrderByKind, OrderBySort, Query, Select, SelectItem,
    SetExpr, Statement, TableFactor, TableWithJoins, visit_expressions_mut,
};
use sqlparser::dialect::MySqlDialect;
use sqlparser::parser::Parser;
use std::ops::ControlFlow;

/// Diagnostic code for SQL that cannot be expressed as pipeline steps.
pub const UNSUPPORTED: &str = "PLAT-SQL-001";

fn refuse(path: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid(path, message)
        .with_code(UNSUPPORTED)
        .with_remediation("see docs/reference/sql.md for the supported subset")
}

/// Replaces every `type: sql` step in `spec.transformations` with its
/// declarative equivalent.
///
/// # Errors
/// Returns a diagnostic when the SQL does not parse or uses a clause outside
/// the supported subset.
pub fn expand(document: &mut Value) -> Result<(), Diagnostic> {
    let Some(steps) = document
        .pointer_mut("/spec/transformations")
        .and_then(Value::as_array_mut)
    else {
        return Ok(());
    };
    if !steps.iter().any(is_sql) {
        return Ok(());
    }
    let mut out = Vec::new();
    for (index, step) in std::mem::take(steps).into_iter().enumerate() {
        if is_sql(&step) {
            out.extend(translate(&step, &format!("spec.transformations[{index}]"))?);
        } else {
            out.push(step);
        }
    }
    *steps = out;
    Ok(())
}

fn is_sql(step: &Value) -> bool {
    step.get("type").and_then(Value::as_str) == Some("sql")
}

fn translate(step: &Value, path: &str) -> Result<Vec<Value>, Diagnostic> {
    let query_path = format!("{path}.query");
    let text = step
        .get("query")
        .and_then(Value::as_str)
        .ok_or_else(|| refuse(&query_path, "give the SELECT statement as text"))?;
    let tables = step.get("tables").and_then(Value::as_object);
    let mut statements = Parser::parse_sql(&MySqlDialect {}, text)
        .map_err(|e| refuse(&query_path, format!("not valid SQL: {e}")))?;
    let (Some(Statement::Query(query)), 1) = (statements.pop(), statements.len() + 1) else {
        return Err(refuse(&query_path, "give exactly one SELECT statement"));
    };
    steps_for(*query, tables, &query_path)
}

/// Qualifiers (`t.col`) are only meaningful in `ON`; elsewhere they are
/// dropped, since the steps work on one flat row.
fn flat(expr: &mut Expr) -> String {
    let _ = visit_expressions_mut(expr, |e| {
        if let Expr::CompoundIdentifier(parts) = e
            && let Some(last) = parts.pop()
        {
            *e = Expr::Identifier(last);
        }
        ControlFlow::<()>::Continue(())
    });
    expr.to_string()
}

fn steps_for(
    query: Query,
    tables: Option<&Map<String, Value>>,
    path: &str,
) -> Result<Vec<Value>, Diagnostic> {
    if query.with.is_some() || query.fetch.is_some() || !query.locks.is_empty() {
        return Err(refuse(
            path,
            "WITH, FETCH and locking clauses are not supported",
        ));
    }
    if let Some(LimitClause::LimitOffset { .. } | LimitClause::OffsetCommaLimit { .. }) =
        query.limit_clause
    {
        return Err(refuse(path, "LIMIT and OFFSET are not supported"));
    }
    let SetExpr::Select(select) = *query.body else {
        return Err(refuse(path, "only a plain SELECT is supported"));
    };
    let mut select = *select;
    if select
        .distinct
        .as_ref()
        .is_some_and(|d| !matches!(d, Distinct::All))
        || select.top.is_some()
        || select.having.is_some() && !matches!(select.group_by, GroupByExpr::Expressions(..))
    {
        return Err(refuse(
            path,
            "DISTINCT, TOP and HAVING without GROUP BY are not supported",
        ));
    }
    let mut out = joins(&select.from, tables, path)?;
    if let Some(mut condition) = select.selection.take() {
        out.push(json!({ "type": "filter", "expression": flat(&mut condition) }));
    }
    let grouped = matches!(&select.group_by, GroupByExpr::Expressions(g, _) if !g.is_empty());
    let ordering = match query.order_by {
        None => Vec::new(),
        Some(order) => match order.kind {
            OrderByKind::Expressions(keys) => sorts(keys, path)?,
            OrderByKind::All(_) => return Err(refuse(path, "ORDER BY ALL is not supported")),
        },
    };
    if grouped {
        out.extend(aggregate(&mut select, path)?);
        out.extend(ordering);
    } else {
        // Plain SQL may order by a column it does not select, so the sort runs
        // first unless it names a column the SELECT computes.
        let computed = computed_names(&select.projection);
        let late = ordering.iter().any(|s| {
            s["field"]
                .as_str()
                .is_some_and(|f| computed.iter().any(|c| c == f))
        });
        if !late {
            out.extend(ordering.clone());
        }
        out.extend(projection(&mut select.projection, path)?);
        if late {
            out.extend(ordering);
        }
    }
    Ok(out)
}

fn computed_names(items: &[SelectItem]) -> Vec<String> {
    items
        .iter()
        .filter_map(|item| match item {
            SelectItem::ExprWithAlias { expr, alias } if !matches!(expr, Expr::Identifier(_)) => {
                Some(alias.value.clone())
            }
            _ => None,
        })
        .collect()
}

fn column(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Identifier(i) => Some(i.value.clone()),
        Expr::CompoundIdentifier(parts) => parts.last().map(|i| i.value.clone()),
        _ => None,
    }
}

fn table_name(factor: &TableFactor, path: &str) -> Result<(String, String), Diagnostic> {
    let TableFactor::Table { name, alias, .. } = factor else {
        return Err(refuse(path, "FROM and JOIN take plain table names"));
    };
    let table = name.to_string();
    let alias = alias
        .as_ref()
        .map_or_else(|| table.clone(), |a| a.name.value.clone());
    Ok((table, alias))
}

fn joins(
    from: &[TableWithJoins],
    tables: Option<&Map<String, Value>>,
    path: &str,
) -> Result<Vec<Value>, Diagnostic> {
    let [only] = from else {
        return Err(refuse(
            path,
            "give exactly one FROM table; the input is the left side",
        ));
    };
    let (_, left) = table_name(&only.relation, path)?;
    let mut out = Vec::new();
    for join in &only.joins {
        let (table, right) = table_name(&join.relation, path)?;
        let (how, constraint) = match &join.join_operator {
            JoinOperator::Join(c) | JoinOperator::Inner(c) => ("inner", c),
            JoinOperator::Left(c) | JoinOperator::LeftOuter(c) => ("left", c),
            JoinOperator::Right(c) | JoinOperator::RightOuter(c) => ("right", c),
            JoinOperator::FullOuter(c) => ("full", c),
            _ => return Err(refuse(path, "use INNER, LEFT, RIGHT or FULL OUTER JOIN")),
        };
        let with = tables.and_then(|t| t.get(&table)).ok_or_else(|| {
            refuse(
                path,
                format!("declare '{table}' under tables: with its connector and config"),
            )
        })?;
        let mut on = Map::new();
        let JoinConstraint::On(condition) = constraint else {
            return Err(refuse(path, "a JOIN needs ON left.col = right.col"));
        };
        equalities(condition, &left, &right, &mut on, path)?;
        out.push(json!({ "type": "join", "with": with, "on": on, "how": how }));
    }
    Ok(out)
}

fn equalities(
    condition: &Expr,
    left: &str,
    right: &str,
    on: &mut Map<String, Value>,
    path: &str,
) -> Result<(), Diagnostic> {
    use sqlparser::ast::BinaryOperator::{And, Eq};
    let Expr::BinaryOp {
        left: a,
        op,
        right: b,
    } = condition
    else {
        return Err(refuse(path, "ON takes equalities joined by AND"));
    };
    match op {
        And => {
            equalities(a, left, right, on, path)?;
            equalities(b, left, right, on, path)
        }
        Eq => {
            let side = |e: &Expr| match e {
                Expr::CompoundIdentifier(p) if p.len() == 2 => {
                    Some((p[0].value.clone(), p[1].value.clone()))
                }
                _ => None,
            };
            let (Some((qa, ca)), Some((qb, cb))) = (side(a), side(b)) else {
                return Err(refuse(path, "write both ON columns as table.column"));
            };
            let (l, r) = if qa == left && qb == right {
                (ca, cb)
            } else if qb == left && qa == right {
                (cb, ca)
            } else {
                return Err(refuse(
                    path,
                    "ON must compare the left table with the joined table",
                ));
            };
            on.insert(l, Value::String(r));
            Ok(())
        }
        _ => Err(refuse(path, "ON takes equalities joined by AND")),
    }
}

fn alias_of(item: &SelectItem, path: &str) -> Result<Option<(Expr, Option<String>)>, Diagnostic> {
    Ok(match item {
        SelectItem::UnnamedExpr(e) => Some((e.clone(), None)),
        SelectItem::ExprWithAlias { expr, alias } => {
            Some((expr.clone(), Some(alias.value.clone())))
        }
        SelectItem::Wildcard(_) => None,
        _ => return Err(refuse(path, "use plain columns, expressions or *")),
    })
}

fn projection(items: &mut [SelectItem], path: &str) -> Result<Vec<Value>, Diagnostic> {
    let star = items.iter().any(|i| matches!(i, SelectItem::Wildcard(_)));
    let mut named = Vec::new();
    for item in items.iter() {
        if let Some((expr, alias)) = alias_of(item, path)? {
            named.push((expr, alias));
        }
    }
    if star && named.is_empty() {
        return Ok(vec![]);
    }
    let mut mapping = Map::new();
    let mut fields = Map::new();
    for (mut expr, alias) in named {
        let plain = column(&expr);
        let name = alias
            .or_else(|| plain.clone())
            .ok_or_else(|| refuse(path, "name each computed column with AS"))?;
        let text = flat(&mut expr);
        mapping.insert(
            name.clone(),
            match &plain {
                Some(c) if matches!(expr, Expr::Identifier(_)) => Value::String(c.clone()),
                _ => json!({ "expression": text }),
            },
        );
        fields.insert(name, Value::String(text));
    }
    Ok(vec![if star {
        json!({ "type": "derive", "fields": fields })
    } else {
        json!({ "type": "project", "mapping": mapping })
    }])
}

fn aggregate(select: &mut Select, path: &str) -> Result<Vec<Value>, Diagnostic> {
    let GroupByExpr::Expressions(keys, _) = &select.group_by else {
        return Err(refuse(path, "GROUP BY ALL is not supported"));
    };
    let group_by: Vec<String> = keys
        .iter()
        .map(|k| column(k).ok_or_else(|| refuse(path, "GROUP BY takes plain columns")))
        .collect::<Result<_, _>>()?;
    let mut measures = Vec::new();
    for item in &select.projection {
        let Some((expr, alias)) = alias_of(item, path)? else {
            return Err(refuse(path, "* cannot be mixed with GROUP BY"));
        };
        if let Some(name) = column(&expr) {
            if !group_by.contains(&name) {
                return Err(refuse(
                    path,
                    format!("'{name}' must be in GROUP BY or inside an aggregate"),
                ));
            }
            continue;
        }
        measures.push(measure(&expr, alias, path)?);
    }
    let mut out = vec![json!({ "type": "aggregate", "group_by": group_by, "measures": measures })];
    if let Some(mut having) = select.having.take() {
        out.push(
            json!({ "type": "filter", "expression": having_text(&mut having, &measures, path)? }),
        );
    }
    Ok(out)
}

fn measure(expr: &Expr, alias: Option<String>, path: &str) -> Result<Value, Diagnostic> {
    let Expr::Function(function) = expr else {
        return Err(refuse(
            path,
            "a grouped query selects group columns and aggregates",
        ));
    };
    let name = function.name.to_string().to_ascii_lowercase();
    if !matches!(name.as_str(), "count" | "sum" | "avg" | "min" | "max") || function.over.is_some()
    {
        return Err(refuse(
            path,
            format!("'{name}' is not supported; use count, sum, avg, min or max"),
        ));
    }
    let FunctionArguments::List(list) = &function.args else {
        return Err(refuse(path, "an aggregate takes one column or *"));
    };
    let field = match list.args.as_slice() {
        [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)] if name == "count" => None,
        [FunctionArg::Unnamed(FunctionArgExpr::Expr(e))] => {
            Some(column(e).ok_or_else(|| refuse(path, "an aggregate takes a plain column"))?)
        }
        _ => return Err(refuse(path, "an aggregate takes one column or *")),
    };
    let label = alias.unwrap_or_else(|| match &field {
        Some(f) => format!("{name}_{f}"),
        None => name.clone(),
    });
    let mut m = json!({ "name": label, "function": name });
    if let Some(f) = field {
        m["field"] = Value::String(f);
    }
    Ok(m)
}

/// HAVING runs after the aggregate, so an aggregate call is replaced by the
/// name of the measure that computes it.
fn having_text(having: &mut Expr, measures: &[Value], path: &str) -> Result<String, Diagnostic> {
    let mut failure = None;
    let _ = visit_expressions_mut(having, |e| {
        if let Expr::Function(_) = e {
            match measure(e, None, path) {
                Ok(wanted) => {
                    let found = measures.iter().find(|m| {
                        m["function"] == wanted["function"] && m.get("field") == wanted.get("field")
                    });
                    if let Some(m) = found {
                        *e = Expr::Identifier(Ident::with_quote(
                            '`',
                            m["name"].as_str().unwrap_or_default(),
                        ));
                    } else {
                        failure = Some(refuse(
                            path,
                            "HAVING may only use aggregates that are selected",
                        ));
                    }
                }
                Err(d) => failure = Some(d),
            }
        }
        ControlFlow::<()>::Continue(())
    });
    failure.map_or_else(|| Ok(flat(having)), Err)
}

/// The sort is stable, so sorting by the last key first and the first key last
/// gives the same order as one multi-key sort, on every executor.
fn sorts(keys: Vec<sqlparser::ast::OrderByExpr>, path: &str) -> Result<Vec<Value>, Diagnostic> {
    let mut out = Vec::new();
    for key in keys.iter().rev() {
        let field =
            column(&key.expr).ok_or_else(|| refuse(path, "ORDER BY takes output column names"))?;
        let order = match key.options.sort {
            Some(OrderBySort::Desc) => "desc",
            _ => "asc",
        };
        out.push(json!({ "type": "sort", "field": field, "order": order }));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(query: &str) -> Result<Vec<Value>, Diagnostic> {
        let mut doc = json!({"spec": {"transformations": [{"type": "sql", "query": query}]}});
        expand(&mut doc)?;
        Ok(doc["spec"]["transformations"]
            .as_array()
            .cloned()
            .unwrap_or_default())
    }

    #[test]
    fn filters_projects_and_sorts() {
        let steps =
            run("SELECT id, upper(name) AS shout FROM input WHERE amount >= 50 ORDER BY id DESC")
                .unwrap();
        assert_eq!(
            steps[0],
            json!({"type":"filter","expression":"amount >= 50"})
        );
        assert_eq!(steps[1], json!({"type":"sort","field":"id","order":"desc"}));
        assert_eq!(steps[2]["type"], "project");
        assert_eq!(steps[2]["mapping"]["id"], "id");
    }

    #[test]
    fn case_expressions_pass_through() {
        let steps =
            run("SELECT *, CASE WHEN amount > 10 THEN 'big' ELSE 'small' END AS size FROM input")
                .unwrap();
        assert_eq!(steps[0]["type"], "derive");
        assert!(
            steps[0]["fields"]["size"]
                .as_str()
                .unwrap()
                .starts_with("CASE WHEN")
        );
    }

    #[test]
    fn groups_and_filters_the_groups() {
        let steps = run("SELECT dept, count(*) AS n, avg(salary) AS pay FROM input GROUP BY dept HAVING count(*) > 1").unwrap();
        assert_eq!(steps[0]["group_by"], json!(["dept"]));
        assert_eq!(
            steps[0]["measures"][1],
            json!({"name":"pay","function":"avg","field":"salary"})
        );
        assert_eq!(steps[1]["expression"], "`n` > 1");
    }

    #[test]
    fn joins_use_the_declared_tables() {
        let mut doc = json!({"spec": {"transformations": [{
            "type": "sql",
            "query": "SELECT * FROM input o LEFT JOIN customers c ON c.id = o.customer_id WHERE o.amount > 1",
            "tables": { "customers": { "connector": "csv", "config": { "path": "/c.csv" } } }
        }]}});
        expand(&mut doc).unwrap();
        let steps = doc["spec"]["transformations"].as_array().unwrap();
        assert_eq!(steps[0]["type"], "join");
        assert_eq!(steps[0]["how"], "left");
        assert_eq!(steps[0]["on"], json!({"customer_id": "id"}));
        assert_eq!(steps[1], json!({"type":"filter","expression":"amount > 1"}));
        let mut missing = json!({"spec": {"transformations": [{
            "type": "sql", "query": "SELECT * FROM input a JOIN other b ON a.x = b.y"
        }]}});
        assert!(
            expand(&mut missing)
                .unwrap_err()
                .message
                .contains("tables:")
        );
    }

    #[test]
    fn refuses_what_it_cannot_express() {
        for q in [
            "SELECT * FROM input LIMIT 5",
            "SELECT DISTINCT a FROM input",
            "SELECT a, count(*) FROM input GROUP BY b",
            "SELECT a FROM input; SELECT b FROM input",
            "DELETE FROM input",
        ] {
            let error = run(q).unwrap_err();
            assert_eq!(error.code, UNSUPPORTED, "{q}");
        }
    }
}
