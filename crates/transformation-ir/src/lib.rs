//! Executor-neutral semantic boundary.
use pipeline_model::Pipeline;
use platform_core::Identifier;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use transformation_ast::Schema;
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
            "project" => Operator::Project,
            "cast" => Operator::Cast,
            "join" => Operator::Join,
            "lookup" => Operator::Lookup,
            "normalize" => Operator::Normalize,
            "denormalize" => Operator::Denormalize,
            "aggregate" => Operator::Aggregate,
            "deduplicate" => Operator::Deduplicate,
            "sort" => Operator::Sort,
            "window" => Operator::Window,
            other => return Err(format!("unsupported transformation type '{other}'")),
        };
        let node_id =
            Identifier::parse(format!("op-{index:04}")).map_err(|error| error.to_string())?;
        nodes.push(IrNode {
            node_id: node_id.clone(),
            operator,
            inputs: vec![input],
            output_schema: vec![],
            properties: serde_json::to_value(&transformation.arguments)
                .map_err(|error| error.to_string())?,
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
