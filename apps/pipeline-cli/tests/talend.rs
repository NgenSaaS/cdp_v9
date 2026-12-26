//! A converted Talend job validates, and a file-to-file job runs end to end.
use pipeline_cli::{RunOptions, StateLocation, run_yaml_with, talend, validate_yaml};

fn item(input: &str, output: &str, action: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<talendfile:ProcessType xmlns:talendfile="http://www.talend.org/mapper">
 <node componentName="tFileInputDelimited">
  <elementParameter name="UNIQUE_NAME" value="tFileInputDelimited_1"/>
  <elementParameter name="FILENAME" value="&quot;{input}&quot;"/>
  <elementParameter name="FIELDSEPARATOR" value="&quot;,&quot;"/>
  <elementParameter name="HEADER" value="1"/>
 </node>
 <node componentName="tMap">
  <elementParameter name="UNIQUE_NAME" value="tMap_1"/>
  <nodeData><inputTables name="row1"/><outputTables name="out1">
    <mapperTableEntries name="customer_id" expression="row1.id"/>
    <mapperTableEntries name="full_name" expression="row1.name"/>
  </outputTables></nodeData>
 </node>
 <node componentName="{output}">
  <elementParameter name="UNIQUE_NAME" value="out_1"/>
  <elementParameter name="FILENAME" value="&quot;/tmp/talend-out-{{run_id}}.csv&quot;"/>
  <elementParameter name="FIELDSEPARATOR" value="&quot;;&quot;"/>
  <elementParameter name="INCLUDEHEADER" value="true"/>
  <elementParameter name="HOST" value="&quot;h&quot;"/><elementParameter name="PORT" value="&quot;5432&quot;"/>
  <elementParameter name="DBNAME" value="&quot;d&quot;"/><elementParameter name="TABLE" value="&quot;customers&quot;"/>
  <elementParameter name="DATA_ACTION" value="{action}"/>
  <metadata connector="FLOW" name="out1"><column name="customer_id" key="true"/><column name="full_name"/></metadata>
 </node>
 <connection source="tFileInputDelimited_1" target="tMap_1" connectorName="FLOW"/>
 <connection source="tMap_1" target="out_1" connectorName="FLOW"/>
</talendfile:ProcessType>"#
    )
}

#[test]
fn converted_jobs_validate_and_a_file_job_runs() {
    let dir = std::env::temp_dir().join(format!("cdp-talend-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let input = dir.join("in.csv");
    std::fs::write(&input, "id,name\n1,Ada\n2,Bo\n").unwrap();
    let out = dir.join("out-{run_id}.csv");
    let job_file = dir.join("Copy_People_0.1.item");
    std::fs::write(
        &job_file,
        item(
            &input.display().to_string(),
            "tFileOutputDelimited",
            "INSERT",
        )
        .replace("/tmp/talend-out-{run_id}.csv", &out.display().to_string()),
    )
    .unwrap();
    let db_file = dir.join("Load_People_0.1.item");
    std::fs::write(
        &db_file,
        item(
            &input.display().to_string(),
            "tPostgresqlOutput",
            "INSERT_OR_UPDATE",
        ),
    )
    .unwrap();
    let converted = talend::convert(std::slice::from_ref(&dir)).unwrap();
    assert_eq!(converted.jobs.len(), 2, "{:?}", converted.notes);
    assert!(
        converted.jobs.iter().all(|j| j.pipeline.is_some()),
        "{:?}",
        converted.notes
    );
    let report = dir.join("converted");
    talend::write(&converted, &report).unwrap();
    for name in ["talend-copy.yaml", "talend-load.yaml"] {
        let yaml = std::fs::read_to_string(report.join(name)).unwrap();
        validate_yaml(&yaml).unwrap_or_else(|e| panic!("{name}: {e:?}\n{yaml}"));
    }
    assert!(report.join("report.md").exists());

    let yaml = std::fs::read_to_string(report.join("talend-copy.yaml")).unwrap();
    let options = RunOptions {
        state: StateLocation::Directory(dir.join("state")),
        evidence_dir: dir.join("evidence"),
        ..RunOptions::default()
    };
    let result = run_yaml_with(&yaml, &options).unwrap_or_else(|e| panic!("{e:?}\n{yaml}"));
    assert_eq!(result.rows_read, 2);
    let written: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().starts_with("out-"))
        .collect();
    assert_eq!(written.len(), 1);
    let text = std::fs::read_to_string(written[0].path()).unwrap();
    assert_eq!(text, "customer_id;full_name\n1;Ada\n2;Bo\n");
}
