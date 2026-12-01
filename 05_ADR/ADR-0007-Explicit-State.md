# ADR-0007: Explicit State

## Status
Accepted

## Decision
Make cursor, watermark, offset and checkpoint contracts first-class.

## Rationale
Makes recovery testable.

## Consequences
Positive: modularity, testability, portability and controlled activation.
Negative: more contract and conformance testing is required.
