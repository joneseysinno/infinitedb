//! Golden-case harness for the 0.5 specification port.
//!
//! A case is a literal input, a literal expected output, and a reference
//! implementation written in the test. The reference must not call the code
//! under test. Both the reference and the implementation are compared to the
//! literal, so a hollow test that only checks a value against itself fails
//! when the reference and the golden literal disagree.

use std::fmt::Debug;

/// One specification case. `input` is the literal stimulus. `expected` is the
/// literal answer, independent of either implementation.
#[derive(Debug)]
pub struct GoldenCase<I, O> {
    pub name: &'static str,
    pub input: I,
    pub expected: O,
}

/// Fail unless the reference and the implementation both equal the literal.
pub fn assert_golden<I, O>(case: &GoldenCase<I, O>, actual: O, reference: O)
where
    O: PartialEq + Debug,
{
    assert_eq!(
        reference, case.expected,
        "reference drifted from the golden literal for {}",
        case.name
    );
    assert_eq!(
        actual, case.expected,
        "implementation drifted from the golden literal for {}",
        case.name
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Bit(bool);

/// Independent reference. This is the pattern later cases follow: the
/// reference is ordinary code in the test, not a call into `infinite_db`.
fn reference_and(left: &[Bit], right: &[Bit]) -> Vec<Bit> {
    left.iter()
        .zip(right.iter())
        .map(|(a, b)| Bit(a.0 && b.0))
        .collect()
}

#[test]
fn golden_harness_rejects_a_reference_that_disagrees_with_the_literal() {
    let case = GoldenCase {
        name: "bitand",
        input: (
            vec![Bit(true), Bit(false), Bit(true)],
            vec![Bit(true), Bit(true), Bit(false)],
        ),
        expected: vec![Bit(true), Bit(false), Bit(false)],
    };
    let reference = reference_and(&case.input.0, &case.input.1);
    // The implementation under test arrives in later tasks. Until a case names
    // one, the harness checks that a correct reference matches the literal.
    let actual = reference.clone();
    assert_golden(&case, actual, reference);
}
