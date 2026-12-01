# Expression AST — TRUE FULL
Nodes: Literal, FieldRef, Unary, Binary, FunctionCall, Case, Cast, NullPredicate.
Function registry metadata includes argument types, return type, null semantics, determinism and executor mappings.
Example: `lower(trim(email))` → FunctionCall(lower, [FunctionCall(trim, [FieldRef(email)])]).
