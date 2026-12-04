//! Arrow record-batch data plane (ADR-0009).
//!
//! * [`types`] maps the canonical IR's semantic types to Arrow types and back.
//! * [`rows`] converts the legacy JSON row representation to and from batches,
//!   so connectors can move to Arrow one at a time.
//! * [`BatchStream`] is the async exchange type between connectors and executors.
//!
//! The crate re-exports `arrow` so every component uses the single pinned version.
pub use arrow;

pub mod rows;
pub mod types;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use platform_core::Diagnostic;

/// Default rows per batch (ADR-0009).
pub const DEFAULT_BATCH_SIZE: usize = 8_192;

/// An async stream of record batches sharing one schema.
pub struct BatchStream {
    schema: SchemaRef,
    inner: BoxStream<'static, Result<RecordBatch, Diagnostic>>,
}

impl BatchStream {
    #[must_use]
    pub fn new(
        schema: SchemaRef,
        inner: BoxStream<'static, Result<RecordBatch, Diagnostic>>,
    ) -> Self {
        Self { schema, inner }
    }

    /// A stream over already-materialised batches.
    #[must_use]
    pub fn from_batches(schema: SchemaRef, batches: Vec<RecordBatch>) -> Self {
        Self::new(schema, stream::iter(batches.into_iter().map(Ok)).boxed())
    }

    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    #[must_use]
    pub fn into_inner(self) -> BoxStream<'static, Result<RecordBatch, Diagnostic>> {
        self.inner
    }

    /// Drains the stream. Use only where the operator semantics require it
    /// (sort) or at sinks that need the full input.
    ///
    /// # Errors
    /// Returns the first error produced by the stream.
    pub async fn collect(self) -> Result<Vec<RecordBatch>, Diagnostic> {
        self.inner.try_collect().await
    }
}

/// Splits a batch into slices of at most `size` rows (zero-copy).
#[must_use]
pub fn rechunk(batch: &RecordBatch, size: usize) -> Vec<RecordBatch> {
    let size = size.max(1);
    let rows = batch.num_rows();
    if rows <= size {
        return vec![batch.clone()];
    }
    (0..rows)
        .step_by(size)
        .map(|offset| batch.slice(offset, size.min(rows - offset)))
        .collect()
}

/// Wraps an Arrow error as a platform diagnostic without leaking data values.
#[must_use]
pub fn arrow_error(context: &str, error: &arrow::error::ArrowError) -> Diagnostic {
    Diagnostic::invalid(context, error.to_string()).with_code("PLAT-DATA-001")
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;

    fn batch(n: i64) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from_iter_values(0..n))]).unwrap()
    }

    #[test]
    fn rechunk_slices_without_losing_rows() {
        let chunks = rechunk(&batch(20_000), DEFAULT_BATCH_SIZE);
        assert_eq!(chunks.len(), 3);
        assert_eq!(
            chunks.iter().map(RecordBatch::num_rows).sum::<usize>(),
            20_000
        );
        assert_eq!(rechunk(&batch(5), 0).len(), 5);
    }

    #[tokio::test]
    async fn stream_round_trip() {
        let b = batch(3);
        let stream = BatchStream::from_batches(b.schema(), vec![b.clone(), b]);
        assert_eq!(stream.schema().fields().len(), 1);
        let batches = stream.collect().await.unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 6);
    }
}
