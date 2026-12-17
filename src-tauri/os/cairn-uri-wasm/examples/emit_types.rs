use cairn_uri::{CairnResource, LabelContext, Surface};
use schemars::generate::SchemaSettings;

fn main() {
    let output = SchemaSettings::draft2020_12()
        .for_serialize()
        .into_generator();
    let input = SchemaSettings::draft2020_12()
        .for_deserialize()
        .into_generator();
    let schemas = serde_json::json!({
        "CairnResource": output.clone().into_root_schema_for::<CairnResource>(),
        "Surface": output.into_root_schema_for::<Surface>(),
        "LabelContext": input.into_root_schema_for::<LabelContext>(),
    });
    println!("{}", serde_json::to_string_pretty(&schemas).unwrap());
}
