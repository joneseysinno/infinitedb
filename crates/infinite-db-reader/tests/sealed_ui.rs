#[test]
fn sealed_function_needs_a_cut() {
    let cases = trybuild::TestCases::new();
    cases.compile_fail("tests/ui/sealed_needs_cut.rs");
    cases.compile_fail("tests/ui/raw_claims.rs");
    cases.compile_fail("tests/ui/live_center.rs");
    cases.compile_fail("tests/ui/live_project.rs");
}
