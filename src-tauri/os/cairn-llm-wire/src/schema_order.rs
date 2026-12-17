use serde::ser::{Error as _, SerializeMap, SerializeSeq};
use serde::{Serialize, Serializer};
use serde_json::{Map, Value};

const SUBSCHEMA_KEYWORDS: &[&str] = &[
    "additionalItems",
    "additionalProperties",
    "allOf",
    "anyOf",
    "contains",
    "else",
    "if",
    "items",
    "not",
    "oneOf",
    "prefixItems",
    "propertyNames",
    "then",
    "unevaluatedItems",
    "unevaluatedProperties",
];

const SUBSCHEMA_MAP_KEYWORDS: &[&str] = &[
    "$defs",
    "definitions",
    "dependentSchemas",
    "patternProperties",
];

pub fn property_order(schema: &Value) -> Vec<&str> {
    let Some(properties) = schema.get("properties").and_then(Value::as_object) else {
        return Vec::new();
    };
    let mut order: Vec<&str> = Vec::with_capacity(properties.len());
    for name in schema
        .get("required")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
    {
        if let Some((key, _)) = properties.get_key_value(name) {
            if !order.contains(&key.as_str()) {
                order.push(key);
            }
        }
    }
    let optional: Vec<&str> = properties
        .keys()
        .map(String::as_str)
        .filter(|key| !order.contains(key))
        .collect();
    order.extend(optional);
    order
}

pub struct OrderedSchema<'a>(pub &'a Value);

impl Serialize for OrderedSchema<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            Value::Object(map) => {
                let mut out = serializer.serialize_map(Some(map.len()))?;
                for (keyword, value) in map {
                    match (keyword.as_str(), value) {
                        ("properties", Value::Object(properties)) => out.serialize_entry(
                            keyword,
                            &OrderedProperties {
                                properties,
                                order: property_order(self.0),
                            },
                        )?,
                        (keyword_name, Value::Object(children))
                            if SUBSCHEMA_MAP_KEYWORDS.contains(&keyword_name) =>
                        {
                            out.serialize_entry(keyword, &SubschemaMap(children))?
                        }
                        (keyword_name, _) if SUBSCHEMA_KEYWORDS.contains(&keyword_name) => {
                            out.serialize_entry(keyword, &OrderedSchema(value))?
                        }
                        _ => out.serialize_entry(keyword, value)?,
                    }
                }
                out.end()
            }
            Value::Array(schemas) => {
                let mut out = serializer.serialize_seq(Some(schemas.len()))?;
                for schema in schemas {
                    out.serialize_element(&OrderedSchema(schema))?;
                }
                out.end()
            }
            other => other.serialize(serializer),
        }
    }
}

struct OrderedProperties<'a> {
    properties: &'a Map<String, Value>,
    order: Vec<&'a str>,
}

impl Serialize for OrderedProperties<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = serializer.serialize_map(Some(self.order.len()))?;
        for name in &self.order {
            out.serialize_entry(name, &OrderedSchema(&self.properties[*name]))?;
        }
        out.end()
    }
}

struct SubschemaMap<'a>(&'a Map<String, Value>);

impl Serialize for SubschemaMap<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = serializer.serialize_map(Some(self.0.len()))?;
        for (name, schema) in self.0 {
            out.serialize_entry(name, &OrderedSchema(schema))?;
        }
        out.end()
    }
}

pub struct OrderedInstance<'a> {
    value: &'a Value,
    schemas: Vec<&'a Value>,
    root: &'a Value,
    path: String,
}

impl<'a> OrderedInstance<'a> {
    pub fn new(value: &'a Value, schema: &'a Value) -> Self {
        Self {
            value,
            schemas: vec![schema],
            root: schema,
            path: String::new(),
        }
    }

    fn child(&self, value: &'a Value, schemas: Vec<&'a Value>, step: &str) -> Self {
        Self {
            value,
            schemas,
            root: self.root,
            path: format!("{}/{step}", self.path),
        }
    }

    fn applicable(&self) -> Vec<&'a Value> {
        let mut out = Vec::new();
        for schema in &self.schemas {
            collect_applicable(schema, self.value, self.root, 0, &mut out);
        }
        out
    }

    fn location(&self) -> String {
        if self.path.is_empty() {
            "the top level".to_string()
        } else {
            format!("`{}`", self.path)
        }
    }
}

pub fn ordered_instance_json(value: &Value, schema: &Value) -> Result<String, String> {
    serde_json::to_string(&OrderedInstance::new(value, schema)).map_err(|e| e.to_string())
}

const MAX_SCHEMA_DEPTH: usize = 16;

fn resolve_ref<'a>(mut schema: &'a Value, root: &'a Value) -> Option<&'a Value> {
    for _ in 0..MAX_SCHEMA_DEPTH {
        match schema
            .get("$ref")
            .and_then(Value::as_str)
            .and_then(|reference| reference.strip_prefix('#'))
        {
            Some(pointer) => schema = root.pointer(pointer)?,
            None => return Some(schema),
        }
    }
    None
}

fn collect_applicable<'a>(
    schema: &'a Value,
    value: &Value,
    root: &'a Value,
    depth: usize,
    out: &mut Vec<&'a Value>,
) {
    if depth > MAX_SCHEMA_DEPTH {
        return;
    }
    let Some(schema) = resolve_ref(schema, root) else {
        return;
    };
    if !admits(schema, value) {
        return;
    }
    out.push(schema);
    for keyword in ["allOf", "anyOf", "oneOf"] {
        for branch in schema
            .get(keyword)
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            collect_applicable(branch, value, root, depth + 1, out);
        }
    }
}

fn admits(schema: &Value, value: &Value) -> bool {
    if !admits_shallow(schema, value) {
        return false;
    }
    let Value::Object(fields) = value else {
        return true;
    };
    let has_required = schema
        .get("required")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .all(|name| fields.contains_key(name));
    if !has_required {
        return false;
    }
    let properties = schema.get("properties").and_then(Value::as_object);
    let closed = schema.get("additionalProperties") == Some(&Value::Bool(false))
        && schema.get("patternProperties").is_none();
    if closed
        && !fields
            .keys()
            .all(|name| properties.is_some_and(|properties| properties.contains_key(name)))
    {
        return false;
    }
    properties
        .into_iter()
        .flatten()
        .filter_map(|(name, field_schema)| Some((field_schema, fields.get(name)?)))
        .all(|(field_schema, field)| admits_shallow(field_schema, field))
}

fn admits_shallow(schema: &Value, value: &Value) -> bool {
    if schema
        .get("const")
        .is_some_and(|expected| expected != value)
    {
        return false;
    }
    if let Some(Value::Array(options)) = schema.get("enum") {
        if !options.contains(value) {
            return false;
        }
    }
    match schema.get("type") {
        Some(Value::String(name)) => type_matches(name, value),
        Some(Value::Array(names)) => names
            .iter()
            .filter_map(Value::as_str)
            .any(|name| type_matches(name, value)),
        _ => true,
    }
}

fn type_matches(name: &str, value: &Value) -> bool {
    match (name, value) {
        ("null", Value::Null)
        | ("boolean", Value::Bool(_))
        | ("string", Value::String(_))
        | ("array", Value::Array(_))
        | ("object", Value::Object(_))
        | ("number", Value::Number(_)) => true,
        ("integer", Value::Number(number)) => {
            number.is_i64()
                || number.is_u64()
                || number.as_f64().is_some_and(|float| float.fract() == 0.0)
        }
        _ => false,
    }
}

impl Serialize for OrderedInstance<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.value {
            Value::Object(fields) => {
                let applicable = self.applicable();
                let shaping: Vec<&Value> = applicable
                    .iter()
                    .copied()
                    .filter(|schema| schema.get("properties").is_some_and(Value::is_object))
                    .collect();
                let mut declared: Vec<&str> = Vec::new();
                for schema in &shaping {
                    let order: Vec<&str> = property_order(schema)
                        .into_iter()
                        .filter(|name| fields.contains_key(*name))
                        .collect();
                    if order.is_empty() || order == declared {
                        continue;
                    }
                    if !declared.is_empty() {
                        return Err(S::Error::custom(format!(
                            "the schema branches that apply at {} list its keys in different orders ({} versus {}), so no one order agrees with what a grammar-constrained provider generates",
                            self.location(),
                            declared.join(", "),
                            order.join(", "),
                        )));
                    }
                    declared = order;
                }
                let mut out = serializer.serialize_map(Some(fields.len()))?;
                for name in &declared {
                    let subschemas = shaping
                        .iter()
                        .filter_map(|schema| schema["properties"].get(*name))
                        .collect();
                    out.serialize_entry(name, &self.child(&fields[*name], subschemas, name))?;
                }
                let extra_schemas: Vec<&Value> = applicable
                    .iter()
                    .filter_map(|schema| schema.get("additionalProperties"))
                    .filter(|value| value.is_object())
                    .collect();
                for (name, value) in fields {
                    if !declared.contains(&name.as_str()) {
                        out.serialize_entry(name, &self.child(value, extra_schemas.clone(), name))?;
                    }
                }
                out.end()
            }
            Value::Array(elements) => {
                let applicable = self.applicable();
                let mut out = serializer.serialize_seq(Some(elements.len()))?;
                for (index, element) in elements.iter().enumerate() {
                    let subschemas = applicable
                        .iter()
                        .filter_map(|schema| {
                            schema
                                .get("prefixItems")
                                .and_then(Value::as_array)
                                .and_then(|prefix| prefix.get(index))
                                .or_else(|| match schema.get("items") {
                                    Some(Value::Array(tuple)) => tuple.get(index),
                                    Some(items @ Value::Object(_)) => Some(items),
                                    _ => None,
                                })
                        })
                        .collect();
                    out.serialize_element(&self.child(element, subschemas, &index.to_string()))?;
                }
                out.end()
            }
            value => value.serialize(serializer),
        }
    }
}

pub struct OrderedSchemaAt<'a> {
    body: &'a Value,
    path: &'a [&'a str],
}

impl<'a> OrderedSchemaAt<'a> {
    pub fn new(body: &'a Value, path: &'a [&'a str]) -> Self {
        Self { body, path }
    }
}

impl Serialize for OrderedSchemaAt<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Some((head, rest)) = self.path.split_first() else {
            return OrderedSchema(self.body).serialize(serializer);
        };
        let Value::Object(map) = self.body else {
            return self.body.serialize(serializer);
        };
        let mut out = serializer.serialize_map(Some(map.len()))?;
        for (key, value) in map {
            if key == head {
                out.serialize_entry(key, &OrderedSchemaAt::new(value, rest))?;
            } else {
                out.serialize_entry(key, value)?;
            }
        }
        out.end()
    }
}

pub fn ordered_schema_json(schema: &Value) -> String {
    serde_json::to_string(&OrderedSchema(schema)).expect("a JSON value always serializes")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn position(text: &str, key: &str) -> usize {
        text.find(&format!("\"{key}\":"))
            .unwrap_or_else(|| panic!("`{key}` missing from {text}"))
    }

    fn assert_listed_in_order(text: &str, keys: &[&str]) {
        for pair in keys.windows(2) {
            assert!(
                position(text, pair[0]) < position(text, pair[1]),
                "`{}` must precede `{}` in {text}",
                pair[0],
                pair[1]
            );
        }
    }

    #[test]
    fn required_properties_lead_in_their_declared_order_then_optional_ones_sort() {
        let schema = json!({
            "type": "object",
            "properties": {
                "zeta": {}, "alpha": {}, "title": {}, "body": {}, "mid": {}
            },
            "required": ["title", "body", "title", "ghost"]
        });
        assert_eq!(
            property_order(&schema),
            ["title", "body", "alpha", "mid", "zeta"]
        );
        assert!(property_order(&json!({ "type": "string" })).is_empty());
    }

    #[test]
    fn every_nested_subschema_is_ordered() {
        let object = |a: &str, b: &str| {
            json!({
                "type": "object",
                "properties": { a: {}, b: {} },
                "required": [b]
            })
        };
        let schema = json!({
            "type": "object",
            "properties": {
                "list": { "type": "array", "items": object("a1", "b1") },
                "choice": { "anyOf": [object("a2", "b2"), { "type": "null" }] },
                "tuple": { "prefixItems": [object("a3", "b3")] },
                "map": { "additionalProperties": object("a4", "b4") },
                "link": { "$ref": "#/$defs/linked" }
            },
            "$defs": { "linked": object("a5", "b5") }
        });
        let text = ordered_schema_json(&schema);
        for level in 1..=5 {
            assert_listed_in_order(&text, &[&format!("b{level}"), &format!("a{level}")]);
        }
        assert_eq!(serde_json::from_str::<Value>(&text).unwrap(), schema);
    }

    #[test]
    fn keyword_values_that_are_not_schemas_are_left_alone() {
        let schema = json!({
            "type": "object",
            "properties": { "b": {}, "a": {} },
            "required": ["b"],
            "default": { "properties": { "z": 1, "y": 2 }, "required": ["z"] }
        });
        let text = ordered_schema_json(&schema);
        assert!(
            text.contains(r#""default":{"properties":{"y":2,"z":1}"#),
            "{text}"
        );
        assert_listed_in_order(&text, &["b", "a"]);
    }

    #[test]
    fn an_instance_is_written_in_its_schemas_order() {
        let schema = json!({
            "type": "object",
            "properties": {
                "title": {}, "content": {}, "summary": {},
                "steps": {
                    "type": "array",
                    "items": { "$ref": "#/$defs/step" }
                }
            },
            "required": ["title", "content", "steps"],
            "$defs": {
                "step": {
                    "type": "object",
                    "properties": { "id": {}, "note": {}, "agent": {} },
                    "required": ["id", "agent"]
                }
            }
        });
        let value = json!({
            "summary": "s", "content": "c", "title": "t", "extra": true,
            "steps": [{ "note": "n", "agent": "a", "id": "1" }]
        });
        let text = serde_json::to_string(&OrderedInstance::new(&value, &schema)).unwrap();
        assert_eq!(
            text,
            r#"{"title":"t","content":"c","steps":[{"id":"1","agent":"a","note":"n"}],"summary":"s","extra":true}"#
        );
    }

    fn nullable_result_schema() -> Value {
        json!({
            "type": "object",
            "properties": {
                "result": {
                    "anyOf": [
                        {
                            "type": "object",
                            "properties": {
                                "title": { "type": "string" },
                                "summary": { "type": "string" }
                            },
                            "required": ["title"]
                        },
                        { "type": "null" }
                    ]
                }
            },
            "required": ["result"]
        })
    }

    #[test]
    fn an_instance_under_a_nullable_object_follows_its_object_branch() {
        let schema = nullable_result_schema();
        let value = json!({ "result": { "summary": "s", "title": "t" } });
        let shown = ordered_instance_json(&value, &schema).unwrap();
        assert_eq!(shown, r#"{"result":{"title":"t","summary":"s"}}"#);
        assert_listed_in_order(&ordered_schema_json(&schema), &["title", "summary"]);
        assert_eq!(
            ordered_instance_json(&json!({ "result": null }), &schema).unwrap(),
            r#"{"result":null}"#
        );
    }

    #[test]
    fn a_discriminated_branch_is_the_one_that_orders_the_instance() {
        let branch = |kind: &str, first: &str, second: &str| {
            json!({
                "type": "object",
                "properties": {
                    "kind": { "const": kind },
                    "alpha": { "type": "string" },
                    "beta": { "type": "string" }
                },
                "required": ["kind", first, second]
            })
        };
        let schema = json!({
            "oneOf": [branch("ab", "alpha", "beta"), branch("ba", "beta", "alpha")]
        });
        let value = json!({ "kind": "ba", "alpha": "a", "beta": "b" });
        assert_eq!(
            ordered_instance_json(&value, &schema).unwrap(),
            r#"{"kind":"ba","beta":"b","alpha":"a"}"#
        );
    }

    #[test]
    fn branches_that_disagree_on_order_are_refused_rather_than_guessed() {
        let branch = |required: &str| {
            json!({
                "type": "object",
                "properties": { "alpha": {}, "beta": {} },
                "required": [required]
            })
        };
        let schema = json!({
            "type": "object",
            "properties": { "pick": { "anyOf": [branch("alpha"), branch("beta")] } }
        });
        let value = json!({ "pick": { "alpha": "a", "beta": "b" } });
        ordered_instance_json(&value, &schema).unwrap_err();
    }

    #[test]
    fn only_the_schema_at_the_path_is_reordered() {
        let body = json!({
            "tools": { "properties": { "b": {}, "a": {} }, "required": ["b"] },
            "format": { "schema": { "properties": { "d": {}, "c": {} }, "required": ["d"] } }
        });
        let text =
            serde_json::to_string(&OrderedSchemaAt::new(&body, &["format", "schema"])).unwrap();
        assert_listed_in_order(&text, &["a", "b"]);
        assert_listed_in_order(&text, &["d", "c"]);
        let plain = json!({ "model": "m", "format": "text" });
        assert_eq!(
            serde_json::to_string(&OrderedSchemaAt::new(&plain, &["format", "schema"])).unwrap(),
            plain.to_string()
        );
    }
}
