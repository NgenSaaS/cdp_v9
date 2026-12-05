//! Small helpers over `roxmltree` for Kettle's element-per-setting XML.

use roxmltree::Node;

/// The first child element with this tag, following a `/`-separated path.
pub(crate) fn find<'a, 'i>(node: Node<'a, 'i>, path: &str) -> Option<Node<'a, 'i>> {
    if path.is_empty() {
        return Some(node);
    }
    path.split('/').try_fold(node, |current, name| {
        current.children().find(|c| c.has_tag_name(name))
    })
}

/// The trimmed text at `path`, or an empty string.
pub(crate) fn text(node: Node<'_, '_>, path: &str) -> String {
    find(node, path)
        .map(|n| {
            n.children()
                .filter(Node::is_text)
                .filter_map(|t| t.text())
                .collect::<String>()
        })
        .unwrap_or_default()
        .trim()
        .to_owned()
}

/// The untrimmed text at `path` (separators may be a single space).
pub(crate) fn raw(node: Node<'_, '_>, path: &str) -> String {
    find(node, path)
        .map(|n| {
            n.children()
                .filter(Node::is_text)
                .filter_map(|t| t.text())
                .collect::<String>()
        })
        .unwrap_or_default()
}

/// Kettle's `Y`/`N` flags.
pub(crate) fn flag(node: Node<'_, '_>, path: &str) -> bool {
    matches!(
        text(node, path).to_ascii_uppercase().as_str(),
        "Y" | "YES" | "TRUE"
    )
}

/// The elements named after the last segment of `path`, under the parent the
/// rest of the path names: `list(step, "fields/field")`.
pub(crate) fn list<'a, 'i>(node: Node<'a, 'i>, path: &str) -> Vec<Node<'a, 'i>> {
    let (parent, name) = path.rsplit_once('/').unwrap_or(("", path));
    let parent = if parent.is_empty() {
        Some(node)
    } else {
        find(node, parent)
    };
    parent
        .map(|p| p.children().filter(|c| c.has_tag_name(name)).collect())
        .unwrap_or_default()
}

/// A number setting; empty or unparseable text gives `default`.
pub(crate) fn number(node: Node<'_, '_>, path: &str, default: i64) -> i64 {
    text(node, path).parse().unwrap_or(default)
}
