//! Excel reading against a real workbook (generated with openpyxl).
use connectors::formats::ExcelReader;
use serde_json::json;

#[test]
fn reads_a_named_sheet_with_typed_cells_as_text() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/orders.xlsx");
    let mut reader =
        ExcelReader::open(&path, &json!({"sheet": "Orders", "skip_rows": 1})).expect("open");
    let batches: Vec<_> = reader.by_ref().map(|b| b.expect("batch")).collect();
    let rows: Vec<_> = batches
        .iter()
        .flat_map(|b| data_batch::rows::batch_to_rows(b).expect("rows"))
        .collect();
    assert_eq!(rows.len(), 3, "the blank row is skipped");
    assert_eq!(rows[0]["id"], json!("1"), "whole numbers have no .0");
    assert_eq!(rows[0]["amount"], json!("120.5"));
    assert_eq!(rows[0]["ordered"], json!("2024-02-29"));
    assert_eq!(rows[1]["ordered"], json!("2024-03-01 09:30:00"));
    assert_eq!(rows[0]["paid"], json!("true"));
    assert_eq!(
        rows[1]["column_6"],
        json!("x"),
        "an empty header gets a position name"
    );
    assert_eq!(rows[2]["customer"], serde_json::Value::Null);
    assert_eq!(reader.stats().records_read, 3);
    let by_number = ExcelReader::open(&path, &json!({"sheet": 1})).expect("first sheet");
    assert_eq!(by_number.schema_names(), vec!["ignore me"]);
    assert!(ExcelReader::open(&path, &json!({"sheet": "Nope"})).is_err());
}
