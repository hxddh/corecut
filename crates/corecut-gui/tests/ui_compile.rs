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
