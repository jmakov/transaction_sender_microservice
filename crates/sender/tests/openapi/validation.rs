//! Apply the same OpenAPI rules to published examples and responses from the running router.
use eyre::OptionExt;
use serde_json::{Value, json};

/// Parse the bundled `docs/openapi.yaml` so tests use the version shipped with this checkout.
///
/// # Errors
/// Returns the YAML parse error if the document cannot be represented as JSON.
pub fn load_spec() -> eyre::Result<Value> {
    Ok(serde_saphyr::from_str(include_str!(
        "../../../../docs/openapi.yaml"
    ))?)
}

/// Check a JSON value against one OpenAPI media type, including format constraints.
///
/// The caller selects `media` from the operation's `content` map and supplies an example
/// or decoded HTTP body. Keep `document.components` at the schema root so references
/// such as `#/components/schemas/Receipt` resolve locally. The caller checks status and headers.
///
/// # Errors
/// Fails on a missing or invalid schema. A body mismatch reports the first failing JSON path.
pub fn validate_body(document: &Value, media: &Value, body: &Value) -> eyre::Result<()> {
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
