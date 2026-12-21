//! Verify the solver-facing examples without database or RPC access.
#[path = "support/contract.rs"]
mod contract;

use eyre::OptionExt;
use serde_json::Value;

#[test]
fn documented_examples_match_their_media_schemas() -> eyre::Result<()> {
    let spec = contract::document()?;
    let paths = spec["paths"].as_object().ok_or_eyre("missing paths")?;
    for path in paths.values() {
        for operation in path.as_object().ok_or_eyre("invalid path item")?.values() {
            let responses = operation["responses"]
                .as_object()
                .ok_or_eyre("missing responses")?;
            for item in responses.values().chain(operation.get("requestBody")) {
                let item = match item.get("$ref").and_then(Value::as_str) {
                    Some(reference) => spec
                        .pointer(
                            reference
                                .strip_prefix('#')
                                .ok_or_eyre("expected local reference")?,
                        )
                        .ok_or_eyre("unknown response reference")?,
                    None => item,
                };
                for media in item["content"]
                    .as_object()
                    .ok_or_eyre("missing media types")?
                    .values()
                {
                    if let Some(example) = media.get("example") {
                        contract::check(&spec, media, example)?;
                    }
                    if let Some(examples) = media.get("examples") {
                        for example in examples
                            .as_object()
                            .ok_or_eyre("invalid examples")?
                            .values()
                        {
                            contract::check(
                                &spec,
                                media,
                                example.get("value").ok_or_eyre("missing example value")?,
                            )?;
                        }
                    }
                }
            }
        }
    }
    Ok(())
}
