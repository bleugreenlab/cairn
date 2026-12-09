//! SQL text builders shared by every crate that binds a variable-length list.

/// `?, ?, ?` for an `IN (...)` list of `n` bound values.
///
/// Bind a list this way rather than as one JSON array read back through
/// `IN (SELECT value FROM json_each(?))`. Turso plans a bound list as an index
/// SEARCH on the column. Beside an equality on another indexed column, a
/// `json_each` list loses to that equality: the engine walks every row the
/// equality matches and tests each against the list. On 5.5k executions that
/// was 5.4 s per issue lookup against 81 ms (cairn/5206); on 221k check
/// observations, tens of seconds per citation read (cairn/8745). Putting the
/// list first, `FROM json_each(?) AS j CROSS JOIN t ON t.key = j.value`, is
/// no remedy: it fixes the list as the outer loop, but whether `t` is then
/// sought by the key or walked by the competing equality differs from table to
/// table (keyed on `check_result_observations`, walked on `issues`).
pub fn placeholders(n: usize) -> String {
    (0..n).map(|_| "?").collect::<Vec<_>>().join(", ")
}

/// The most values one bound `IN` list carries. A caller with more splits its
/// input into chunks of this size, which keeps every statement well under the
/// engine's bind-variable limit however large a listing gets.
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
