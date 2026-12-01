use anyhow::Result;
use serde::Deserialize;
use std::fs::File;
#[derive(Debug, Deserialize)] struct Pipeline { name: String, profile: String }
fn main() -> Result<()> { let f=File::open("pipeline.yaml")?; let p:Pipeline=serde_yaml::from_reader(f)?; println!("pipeline={} profile={}",p.name,p.profile); Ok(()) }
