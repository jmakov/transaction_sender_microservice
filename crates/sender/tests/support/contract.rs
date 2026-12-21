//! Compile the media schema from the checked-in contract, keeping component references local.
use eyre::OptionExt;
use serde_json::{Value, json};

pub fn document() -> eyre::Result<Value> {
    Ok(serde_saphyr::from_str(include_str!(
        "../../../../docs/openapi.yaml"
    ))?)
}

pub fn check(document: &Value, media: &Value, body: &Value) -> eyre::Result<()> {
    let schema = media
        .get("schema")
        .ok_or_eyre("missing OpenAPI media schema")?;
    let root = json!({"components": document["components"], "allOf": [schema]});
    let validator = jsonschema::draft202012::options()
        .should_validate_formats(true)
        .build(&root)?;
    validator
        .validate(body)
        .map_err(|error| eyre::eyre!("OpenAPI mismatch at {}: {error}", error.instance_path()))
}
