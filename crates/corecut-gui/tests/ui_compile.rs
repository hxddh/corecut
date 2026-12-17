//! The TSX entry builds against NSH's and Corecut's UI sets.
#[test]
fn tsx_compiles() {
    let sets = vec![nsh_base::registry(), corecut_gui::registry()];
    if let Err(e) =
        nsh_testing::compile_tsx(concat!(env!("CARGO_MANIFEST_DIR"), "/app/App.tsx"), &sets)
    {
        panic!("{e}");
    }
}

/// Colors handed to native props (a `Plot`'s `colorScale`, a style's color)
/// are parsed as CSS colors, which have no `var()`: a range with one is
/// rejected whole and the marks fall back to `currentColor` (black tiles).
/// Theme colors go through `token("…")`, which gives the shown appearance's.
#[test]
fn no_css_variables_in_color_strings() {
    fn walk(dir: &std::path::Path, hits: &mut Vec<String>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path
                .file_name()
                .is_some_and(|n| n == ".nsh" || n == "node_modules")
            {
                continue;
            }
            if path.is_dir() {
                walk(&path, hits);
            } else if path.extension().is_some_and(|e| e == "ts" || e == "tsx") {
                let text = std::fs::read_to_string(&path).unwrap();
                for (i, line) in text.lines().enumerate() {
                    if line.contains("\"var(--")
                        || line.contains("'var(--")
                        || line.contains("`var(--")
                    {
                        hits.push(format!("{}:{}: {}", path.display(), i + 1, line.trim()));
                    }
                }
            }
        }
    }
    let mut hits = Vec::new();
    walk(
        std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/app")),
        &mut hits,
    );
    assert!(
        hits.is_empty(),
        "use token(\"…\") instead of var(--…):\n{}",
        hits.join("\n")
    );
}
