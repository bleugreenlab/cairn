//! `cairn-cfg-gates --os <os> --root <crate root> [--format nextest-filterset|json]`
//!
//! Prints what a crate gates to one OS: the nextest filterset selecting its
//! gated modules and tests (the default, empty when there are none), or every
//! gated span as JSON. Exits 2 naming the problem on bad arguments or a module
//! tree it cannot walk.

use cairn_cfg_gates::{gated_spans, nextest_filterset, FsSource};

fn main() {
    match run(std::env::args().skip(1).collect()) {
        Ok(out) => println!("{out}"),
        Err(error) => {
            eprintln!("cairn-cfg-gates: {error}");
            std::process::exit(2);
        }
    }
}

fn run(args: Vec<String>) -> Result<String, String> {
    let mut os = None;
    let mut root = None;
    let mut format = "nextest-filterset".to_string();
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let (flag, inline) = match arg.split_once('=') {
            Some((flag, value)) => (flag.to_string(), Some(value.to_string())),
            None => (arg, None),
        };
        let mut value = || {
            inline
                .clone()
                .or_else(|| args.next())
                .ok_or_else(|| format!("{flag} needs a value"))
        };
        match flag.as_str() {
            "--os" => os = Some(value()?),
            "--root" => root = Some(value()?),
            "--format" => format = value()?,
            other => return Err(format!("unknown argument {other}")),
        }
    }
    let os = os.ok_or("--os is required")?;
    let root = root.ok_or("--root is required")?;
    let spans = gated_spans(&root, &os, &FsSource)?;
    match format.as_str() {
        "nextest-filterset" => Ok(nextest_filterset(&spans)),
        "json" => serde_json::to_string(&spans).map_err(|error| error.to_string()),
        other => Err(format!(
            "--format takes nextest-filterset or json, got {other}"
        )),
    }
}
