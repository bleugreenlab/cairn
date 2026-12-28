use turso::Value;

pub fn text_in_list(values: &[String]) -> (String, Vec<Value>) {
    let placeholders = placeholders(values.len());
    let params = values
        .iter()
        .map(|value| Value::Text(value.clone()))
        .collect();
    (placeholders, params)
}

// WHY: a bound json_each list loses to a competing equality on another indexed
// column, so each value is bound as its own placeholder.
pub fn placeholders(n: usize) -> String {
    (0..n).map(|_| "?").collect::<Vec<_>>().join(", ")
}

// WHY: keeps each bound statement under the engine's bind-variable limit.
pub const IN_LIST_CHUNK: usize = 500;

#[cfg(test)]
mod tests {
    use super::placeholders;

    #[test]
    fn placeholders_join_one_marker_per_value() {
        assert_eq!(placeholders(0), "");
        assert_eq!(placeholders(1), "?");
        assert_eq!(placeholders(3), "?, ?, ?");
    }
}
