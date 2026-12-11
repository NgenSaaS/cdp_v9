//! Executor-neutral semantic boundary.
use crate::ast::Schema;
use pipeline_model::Pipeline;
use platform_core::Identifier;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Operator {
    Scan,
    Filter,
    Project,
    Cast,
    Join,
    Lookup,
    Normalize,
    Denormalize,
    Aggregate,
    Deduplicate,
    Sort,
    Window,
    /// Data quality rules (E7-2).
    Quality,
    Sink,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct IrNode {
    pub node_id: Identifier,
    pub operator: Operator,
    #[serde(default)]
    pub inputs: Vec<Identifier>,
    #[serde(default)]
    pub output_schema: Schema,
    #[serde(default)]
    pub properties: serde_json::Value,
    #[serde(default)]
    pub provenance: Vec<String>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CanonicalIr {
    pub version: String,
    pub nodes: Vec<IrNode>,
}
impl CanonicalIr {
    pub fn validate(&self) -> Result<(), String> {
        let mut identifiers = BTreeSet::new();
        for n in &self.nodes {
            if !identifiers.insert(n.node_id.as_str()) {
                return Err(format!("duplicate node identifier {}", n.node_id));
            }
            if n.operator == Operator::Scan && !n.inputs.is_empty() {
                return Err(format!("scan node {} cannot have inputs", n.node_id));
            }
            if n.operator != Operator::Scan && n.inputs.is_empty() {
                return Err(format!(
                    "{} node {} requires an input",
                    format!("{:?}", n.operator).to_lowercase(),
                    n.node_id
                ));
            }
            if n.inputs
                .iter()
                .any(|i| !self.nodes.iter().any(|candidate| candidate.node_id == *i))
            {
                return Err(format!("{} references an unknown input", n.node_id));
            }
            if n.provenance.is_empty() {
                return Err(format!("{} is missing provenance", n.node_id));
            }
        }
        Ok(())
    }
}

/// Transformation arguments as IR properties. Expressions are parsed here so a
/// syntax error stops planning; `derive` becomes a projection that keeps its input.
fn properties(
    transformation: &pipeline_model::Transformation,
    index: usize,
) -> Result<serde_json::Value, String> {
    let mut properties =
        serde_json::to_value(&transformation.arguments).map_err(|error| error.to_string())?;
    let check = |text: &serde_json::Value, path: &str| -> Result<(), String> {
        let text = text
            .as_str()
            .ok_or_else(|| format!("{path} must be an expression string"))?;
        crate::parser::parse(text)
            .map(|_| ())
            .map_err(|d| format!("{path}: {}", d.message))
    };
    let here = format!("spec.transformations[{index}]");
    for key in ["expression", "condition"] {
        if let Some(text) = properties.get(key) {
            check(text, &format!("{here}.{key}"))?;
        }
    }
    if let Some(mapping) = properties
        .get("mapping")
        .and_then(serde_json::Value::as_object)
    {
        for (name, value) in mapping {
            if let Some(text) = value.get("expression") {
                check(text, &format!("{here}.mapping.{name}"))?;
            }
        }
    }
    if let Some(rules) = properties
        .get("rules")
        .and_then(serde_json::Value::as_array)
    {
        for (i, rule) in rules.iter().enumerate() {
            if let Some(text) = rule.get("check") {
                check(text, &format!("{here}.rules[{i}].check"))?;
            }
        }
    }
    if transformation.kind == "derive" {
        let fields = properties
            .get("fields")
            .and_then(serde_json::Value::as_object)
            .ok_or_else(|| format!("{here}.fields must map column names to expressions"))?;
        let mut mapping = serde_json::Map::new();
        for (name, text) in fields {
            check(text, &format!("{here}.fields.{name}"))?;
            mapping.insert(name.clone(), serde_json::json!({ "expression": text }));
        }
        properties = serde_json::json!({ "mapping": mapping, "keep_input": true });
    }
    Ok(properties)
}

/// Compiles declarative intent into stable, executor-neutral semantic nodes.
pub fn compile_pipeline(pipeline: &Pipeline) -> Result<CanonicalIr, String> {
    let mut nodes = Vec::new();
    let scan = Identifier::parse("scan").map_err(|error| error.to_string())?;
    nodes.push(IrNode {
        node_id: scan.clone(),
        operator: Operator::Scan,
        inputs: vec![],
        output_schema: vec![],
        properties: serde_json::json!({"connector": pipeline.spec.source.connector}),
        provenance: vec!["spec.source".into()],
    });
    let mut input = scan;
    for (index, transformation) in pipeline.spec.transformations.iter().enumerate() {
        let operator = match transformation.kind.as_str() {
            "filter" => Operator::Filter,
            "project" | "derive" => Operator::Project,
            "cast" => Operator::Cast,
            "join" => Operator::Join,
            "lookup" => Operator::Lookup,
            "normalize" => Operator::Normalize,
            "denormalize" => Operator::Denormalize,
            "aggregate" => Operator::Aggregate,
            "deduplicate" => Operator::Deduplicate,
            "sort" => Operator::Sort,
            "window" => Operator::Window,
            "quality" => Operator::Quality,
            other => return Err(format!("unsupported transformation type '{other}'")),
        };
        let node_id =
            Identifier::parse(format!("op-{index:04}")).map_err(|error| error.to_string())?;
        nodes.push(IrNode {
            node_id: node_id.clone(),
            operator,
            inputs: vec![input],
            output_schema: vec![],
            properties: properties(transformation, index)?,
            provenance: vec![format!("spec.transformations[{index}]")],
        });
        input = node_id;
    }
    let sink = Identifier::parse("sink").map_err(|error| error.to_string())?;
    nodes.push(IrNode {
        node_id: sink,
        operator: Operator::Sink,
        inputs: vec![input],
        output_schema: vec![],
        properties: serde_json::json!({"connector":pipeline.spec.sink.connector}),
        provenance: vec!["spec.sink".into()],
    });
    let ir = CanonicalIr {
        version: "platform/ir/v1".into(),
        nodes,
    };
    ir.validate()?;
    Ok(ir)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn compilation_is_deterministic() {
        let p=Pipeline::parse_yaml("apiVersion: platform/v1\nkind: Pipeline\nmetadata: { name: p }\nspec: { profile: lean, source: { connector: csv }, transformations: [{ type: filter, field: x }], sink: { connector: postgresql } }").unwrap();
        assert_eq!(compile_pipeline(&p).unwrap(), compile_pipeline(&p).unwrap());
    }
    #[test]
    fn sql_and_yaml_versions_compile_to_the_same_ir() {
        let head = "apiVersion: platform/v1\nkind: Pipeline\nmetadata: { name: p }\nspec:\n  profile: lean\n  source: { connector: csv }\n  sink: { connector: postgresql }\n  transformations:\n";
        let sql = format!(
            "{head}    - type: sql\n      query: \"SELECT dept, count(*) AS n, sum(pay) AS total FROM input WHERE active = true AND pay > 10 GROUP BY dept HAVING count(*) > 1 ORDER BY total DESC, dept\"\n"
        );
        let yaml = format!(
            "{head}    - {{ type: filter, expression: 'active = true AND pay > 10' }}\n    - {{ type: aggregate, group_by: [dept], measures: [{{ name: n, function: count }}, {{ name: total, function: sum, field: pay }}] }}\n    - {{ type: filter, expression: '`n` > 1' }}\n    - {{ type: sort, field: dept, order: asc }}\n    - {{ type: sort, field: total, order: desc }}\n"
        );
        let a = compile_pipeline(&Pipeline::parse_yaml(&sql).unwrap()).unwrap();
        let b = compile_pipeline(&Pipeline::parse_yaml(&yaml).unwrap()).unwrap();
        assert_eq!(a, b);
    }
    #[test]
    fn a_case_expression_in_sql_is_a_derived_column() {
        let doc = "apiVersion: platform/v1\nkind: Pipeline\nmetadata: { name: p }\nspec:\n  profile: lean\n  source: { connector: csv }\n  sink: { connector: postgresql }\n  transformations:\n    - type: sql\n      query: \"SELECT *, CASE WHEN pay > 10 THEN 'high' ELSE 'low' END AS band FROM input\"\n";
        let ir = compile_pipeline(&Pipeline::parse_yaml(doc).unwrap()).unwrap();
        assert_eq!(ir.nodes[1].operator, Operator::Project);
        assert!(
            ir.nodes[1].properties["mapping"]["band"]["expression"]
                .as_str()
                .unwrap()
                .contains("CASE WHEN")
        );
    }
    #[test]
    fn rejects_duplicate_node_identifier() {
        let node = IrNode {
            node_id: Identifier::parse("scan").unwrap(),
            operator: Operator::Scan,
            inputs: vec![],
            output_schema: vec![],
            properties: serde_json::Value::Null,
            provenance: vec!["source".into()],
        };
        let ir = CanonicalIr {
            version: "platform/ir/v1".into(),
            nodes: vec![node.clone(), node],
        };
        assert!(ir.validate().unwrap_err().contains("duplicate"));
    }
}
