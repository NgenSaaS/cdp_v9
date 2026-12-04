use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use transformation::ir::CanonicalIr;
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LineageEdge {
    pub from: String,
    pub to: String,
}
pub fn derive(ir: &CanonicalIr) -> Vec<LineageEdge> {
    let mut edges = ir
        .nodes
        .iter()
        .flat_map(|node| {
            node.inputs.iter().map(move |input| LineageEdge {
                from: input.to_string(),
                to: node.node_id.to_string(),
            })
        })
        .collect::<Vec<_>>();
    edges.sort_by(|left, right| (&left.from, &left.to).cmp(&(&right.from, &right.to)));
    edges.dedup();
    edges
}

pub fn derive_validated(ir: &CanonicalIr) -> Result<Vec<LineageEdge>, String> {
    ir.validate()?;
    Ok(derive(ir))
}

#[must_use]
pub fn downstream(edges: &[LineageEdge], node: &str) -> BTreeSet<String> {
    edges
        .iter()
        .filter(|edge| edge.from == node)
        .map(|edge| edge.to.clone())
        .collect()
}

#[must_use]
pub fn upstream(edges: &[LineageEdge], node: &str) -> BTreeSet<String> {
    edges
        .iter()
        .filter(|edge| edge.to == node)
        .map(|edge| edge.from.clone())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use platform_core::Identifier;
    use transformation::ir::{IrNode, Operator};

    #[test]
    fn derives_sorted_queryable_edges() {
        let ir = CanonicalIr {
            version: "platform/v1".into(),
            nodes: vec![
                IrNode {
                    node_id: Identifier::parse("scan").unwrap(),
                    operator: Operator::Scan,
                    inputs: vec![],
                    output_schema: vec![],
                    properties: serde_json::Value::Null,
                    provenance: vec!["source".into()],
                },
                IrNode {
                    node_id: Identifier::parse("sink").unwrap(),
                    operator: Operator::Sink,
                    inputs: vec![Identifier::parse("scan").unwrap()],
                    output_schema: vec![],
                    properties: serde_json::Value::Null,
                    provenance: vec!["sink".into()],
                },
            ],
        };
        let edges = derive_validated(&ir).unwrap();
        assert_eq!(downstream(&edges, "scan"), BTreeSet::from(["sink".into()]));
        assert_eq!(upstream(&edges, "sink"), BTreeSet::from(["scan".into()]));
    }
}
