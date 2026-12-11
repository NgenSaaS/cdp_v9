//! Converter suite: the sample estate under `fixtures/estate` and smaller
//! cases for branches, fan-out, file inputs, jobs and failures.

use kettle::{Conversion, Input, Options, Severity, Status, convert};
use std::path::{Path, PathBuf};

fn validate(yaml: &str) -> Result<(), Vec<String>> {
    let pipeline = pipeline_model::Pipeline::parse_yaml(yaml)
        .map_err(|d| d.into_iter().map(|d| d.message).collect::<Vec<_>>())?;
    let errors: Vec<String> = pipeline_model::validation::validate_pipeline(&pipeline)
        .into_iter()
        .filter(platform_core::Diagnostic::is_error)
        .map(|d| format!("{}: {}", d.code, d.message))
        .collect();
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

fn estate() -> Conversion {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/estate");
    let mut inputs: Vec<Input> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "ktr" || e == "kjb"))
        .map(|path| Input {
            text: std::fs::read_to_string(&path).unwrap(),
            path,
        })
        .collect();
    inputs.sort_by(|a, b| a.path.cmp(&b.path));
    let options = Options {
        timezone: "Asia/Kolkata".into(),
    };
    convert(&inputs, &options, &validate)
}

fn one(name: &str, xml: &str) -> Conversion {
    let input = Input {
        path: PathBuf::from(format!("in/{name}")),
        text: xml.to_owned(),
    };
    convert(&[input], &Options::default(), &validate)
}

fn yaml<'a>(c: &'a Conversion, name: &str) -> &'a str {
    &c.pipelines
        .iter()
        .find(|p| p.name == name)
        .unwrap_or_else(|| panic!("no {name}"))
        .yaml
}

fn status(c: &Conversion, file_end: &str) -> Status {
    c.outcomes
        .iter()
        .find(|o| o.file.ends_with(file_end))
        .unwrap()
        .status
}

#[test]
fn the_sample_estate_converts_with_a_report() {
    let c = estate();
    assert_eq!(status(&c, "load_orders.ktr"), Status::Converted);
    assert_eq!(status(&c, "daily_sales.ktr"), Status::Converted);
    assert_eq!(status(&c, "customers.ktr"), Status::Converted);
    assert_eq!(status(&c, "legacy_scoring.ktr"), Status::NeedsEdits);
    assert_eq!(
        status(&c, "nightly.kjb"),
        Status::NeedsEdits,
        "the MAIL entry"
    );
    assert_eq!(kettle::report::tally(&c, "transformation").percent(), 75);

    let orders = yaml(&c, "load-orders");
    for expected in [
        "ordered_on: to_date(ordered_on, '%d/%m/%Y')",
        "unit_price: cast(unit_price as decimal(12,2))",
        "expression: ((status = 'ACTIVE') and (qty > 0))",
        "total_with_tax: total + (total * tax_rate / 100)",
        "region_code: code",
        "region_name: coalesce(region_name, 'Unknown')",
        "region: region_name",
        "mode: replace",
        "cron: 30 2 * * *",
        "timezone: Asia/Kolkata",
        "profile: standard",
    ] {
        assert!(
            orders.contains(expected),
            "{expected} missing from\n{orders}"
        );
    }
    let sales = yaml(&c, "daily-sales");
    assert!(sales.contains("depends_on:\n    - load-orders"), "{sales}");
    assert!(sales.contains("sale_date: ordered_on"));
    assert!(
        !sales.contains("type: sort"),
        "sorts that only fed GroupBy are dropped"
    );
    let customers = yaml(&c, "customers");
    assert!(
        customers.contains("connector: odbc"),
        "Oracle goes through ODBC"
    );
    assert!(customers.contains("how: left"));
    assert!(customers.contains("load_seq: 1000 + (load_seq - 1) * 1"));
    assert!(
        !customers.contains("depends_on"),
        "customers has no upstream"
    );
    let legacy = yaml(&c, "legacy-scoring");
    assert!(legacy.contains("# TODO: Score in JS (ScriptValueMod)"));
    // A Kettle variable becomes a run parameter read from the environment,
    // as Kettle reads it, so it is a warning rather than an edit.
    assert!(
        !legacy.contains("# TODO: Scores in (TableInput)"),
        "{legacy}"
    );
    assert!(
        legacy.contains("parameters:\n    RUN_DATE:\n      env: RUN_DATE"),
        "{legacy}"
    );
    assert!(legacy.contains("run_date = '${RUN_DATE}'"));
    assert!(
        c.findings
            .iter()
            .any(|f| f.severity == kettle::Severity::Warning
                && f.message.contains("${RUN_DATE}: it is a run parameter"))
    );

    // Every generated document satisfies the editor schema (E2-5).
    let validator = jsonschema::draft7::new(&pipeline_model::schema::json_schema()).unwrap();
    for pipeline in &c.pipelines {
        let document: serde_json::Value = serde_yaml_ng::from_str(&pipeline.yaml).unwrap();
        let problems: Vec<String> = validator
            .iter_errors(&document)
            .map(|e| e.to_string())
            .collect();
        assert_eq!(problems, Vec::<String>::new(), "{}", pipeline.name);
    }

    let blockers = kettle::report::blockers(&c);
    assert!(
        blockers.contains(&("ScriptValueMod".into(), 1)),
        "{blockers:?}"
    );
    let report = kettle::report::markdown(&c);
    assert!(
        report.contains("3 of 4 converted without manual edits (75%)"),
        "{report}"
    );
    assert!(report.contains("secret://kettle-dwh"));
    for finding in &c.findings {
        assert!(
            !finding.message.contains("Encrypted"),
            "passwords are never read"
        );
        assert!(!finding.message.contains("dwh.internal"), "nor host names");
    }
}

const BRANCHES: &str = r"<transformation><info><name>Split Customers</name></info>
<order>
  <hop><from>in</from><to>is vip</to></hop>
  <hop><from>is vip</from><to>vip out</to></hop>
  <hop><from>is vip</from><to>rest out</to></hop>
</order>
<step><name>in</name><type>CsvInput</type><filename>/data/c.csv</filename><header>Y</header></step>
<step><name>is vip</name><type>FilterRows</type><send_true_to>vip out</send_true_to><send_false_to>rest out</send_false_to>
  <compare><condition><negate>N</negate><leftvalue>tier</leftvalue><function>IN LIST</function>
  <value><type>String</type><text>G;P</text><isnull>N</isnull></value></condition></compare></step>
<step><name>vip out</name><type>TableOutput</type><connection>db</connection><table>vip</table></step>
<step><name>rest out</name><type>TableOutput</type><connection>db</connection><table>rest</table></step>
<connection><name>db</name><type>MSSQL</type></connection>
</transformation>";

#[test]
fn each_output_is_a_pipeline_and_the_false_branch_is_negated() {
    let c = one("split.ktr", BRANCHES);
    assert_eq!(
        status(&c, "split.ktr"),
        Status::Converted,
        "{:?}",
        c.findings
    );
    let vip = yaml(&c, "split-customers-vip-out");
    assert!(vip.contains("expression: tier in ('G', 'P')"), "{vip}");
    assert!(vip.contains("connector: sqlserver"));
    let rest = yaml(&c, "split-customers-rest-out");
    assert!(
        rest.contains("expression: not coalesce(tier in ('G', 'P'), false)"),
        "{rest}"
    );
    assert!(c.findings.iter().any(|f| f.message.contains("2 pipelines")));
}

#[test]
fn unsupported_shapes_are_reported_not_guessed() {
    let merged = r"<transformation><info><name>m</name></info>
      <order><hop><from>a</from><to>all</to></hop><hop><from>b</from><to>all</to></hop>
             <hop><from>all</from><to>out</to></hop></order>
      <step><name>a</name><type>CsvInput</type><filename>a.csv</filename></step>
      <step><name>b</name><type>CsvInput</type><filename>b.csv</filename></step>
      <step><name>all</name><type>Dummy</type></step>
      <step><name>out</name><type>TextFileOutput</type></step></transformation>";
    let c = one("m.ktr", merged);
    assert_eq!(status(&c, "m.ktr"), Status::NotConverted);
    assert!(
        c.findings
            .iter()
            .any(|f| f.message.contains("merges 2 streams")),
        "{:?}",
        c.findings
    );

    let distributed = r"<transformation><info><name>d</name></info>
      <order><hop><from>a</from><to>calc</to></hop><hop><from>calc</from><to>x</to></hop><hop><from>calc</from><to>y</to></hop></order>
      <step><name>a</name><type>CsvInput</type><filename>a.csv</filename></step>
      <step><name>calc</name><type>Constant</type><distribute>Y</distribute>
        <fields><field><name>k</name><type>Integer</type><nullif>1</nullif></field></fields></step>
      <step><name>x</name><type>TableOutput</type><connection>c</connection><table>x</table></step>
      <step><name>y</name><type>TextFileOutput</type></step>
      <connection><name>c</name><type>POSTGRESQL</type></connection></transformation>";
    let c = one("d.ktr", distributed);
    assert_eq!(status(&c, "d.ktr"), Status::NeedsEdits);
    let manual: Vec<&str> = c
        .findings
        .iter()
        .filter(|f| f.severity == Severity::Manual)
        .map(|f| f.message.as_str())
        .collect();
    assert!(
        manual.iter().any(|m| m.contains("distributed round-robin")),
        "{manual:?}"
    );
    assert!(
        manual.iter().any(|m| m.contains("no delimited-file sink")),
        "{manual:?}"
    );

    let c = one("broken.ktr", "<transformation><step>");
    assert!(c.findings[0].message.starts_with("not readable XML"));
}

#[test]
fn file_inputs_map_to_csv_fixed_width_and_excel() {
    let xml = r"<transformation><info><name>files</name></info>
      <order><hop><from>fixed</from><to>out</to></hop>
             <hop><from>sheet</from><to>out2</to></hop></order>
      <step><name>fixed</name><type>TextFileInput</type><file_type>Fixed</file_type>
        <file><name>${Internal.Transformation.Filename.Directory}/inbox</name><filemask>bank_.*\.txt</filemask></file>
        <header>Y</header><nr_headerlines>1</nr_headerlines>
        <fields><field><name>account</name><type>String</type><position>0</position><length>10</length></field>
                <field><name>amount</name><type>Number</type><position>10</position><length>12</length></field></fields></step>
      <step><name>out</name><type>TableOutput</type><connection>c</connection><table>bank</table></step>
      <step><name>sheet</name><type>ExcelInput</type><header>Y</header><file><name>q1.xlsx</name></file>
        <sheets><sheet><name>Orders</name><startrow>2</startrow><startcol>0</startcol></sheet></sheets></step>
      <step><name>out2</name><type>TableOutput</type><connection>c</connection><table>q1</table></step>
      <connection><name>c</name><type>MYSQL</type></connection></transformation>";
    let c = one("files.ktr", xml);
    let fixed = yaml(&c, "files-out");
    assert!(fixed.contains("connector: fixed_width"), "{fixed}");
    assert!(fixed.contains("path: in/inbox/bank_*.txt"), "{fixed}");
    assert!(fixed.contains("start: 11"), "positions become 1-based");
    assert!(fixed.contains("amount: cast(amount as float)"));
    assert!(fixed.contains("connector: mysql"));
    let excel = yaml(&c, "files-out2");
    assert!(
        excel.contains("sheet: Orders") && excel.contains("skip_rows: 2"),
        "{excel}"
    );
}

#[test]
fn job_schedules_and_their_limits() {
    let trans = r"<transformation><info><name>t</name></info>
      <order><hop><from>a</from><to>b</to></hop></order>
      <step><name>a</name><type>CsvInput</type><filename>a.csv</filename></step>
      <step><name>b</name><type>TableOutput</type><connection>c</connection><table>t</table></step>
      <connection><name>c</name><type>POSTGRESQL</type></connection></transformation>";
    let job = |start: &str| {
        format!(
            "<job><name>j</name><entries>
              <entry><name>START</name><type>SPECIAL</type><start>Y</start>{start}</entry>
              <entry><name>run</name><type>TRANS</type><filename>${{Internal.Entry.Current.Directory}}/t.ktr</filename></entry>
             </entries><hops><hop><from>START</from><to>run</to><evaluation>Y</evaluation><unconditional>Y</unconditional></hop></hops></job>"
        )
    };
    let run = |start: &str| {
        let inputs = [
            Input {
                path: "jobs/t.ktr".into(),
                text: trans.into(),
            },
            Input {
                path: "jobs/j.kjb".into(),
                text: job(start),
            },
        ];
        convert(&inputs, &Options::default(), &validate)
    };
    let every_15 = run(
        "<repeat>Y</repeat><schedulerType>1</schedulerType><intervalMinutes>15</intervalMinutes>",
    );
    assert!(
        yaml(&every_15, "t").contains("cron: '*/15 * * * *'"),
        "{}",
        yaml(&every_15, "t")
    );
    assert_eq!(
        status(&every_15, "j.kjb"),
        Status::Converted,
        "{:?}",
        every_15.findings
    );
    let weekly = run(
        "<repeat>Y</repeat><schedulerType>3</schedulerType><hour>6</hour><minutes>5</minutes><weekDay>1</weekDay>",
    );
    assert!(yaml(&weekly, "t").contains("cron: 5 6 * * 1"));
    let odd = run(
        "<repeat>Y</repeat><schedulerType>1</schedulerType><intervalMinutes>7</intervalMinutes>",
    );
    assert_eq!(status(&odd, "j.kjb"), Status::NeedsEdits);
    let external = run("<repeat>N</repeat>");
    assert!(yaml(&external, "t").contains("lifecycle: one_time"));
    assert!(
        external
            .findings
            .iter()
            .any(|f| f.message.contains("no schedule of its own"))
    );
}
