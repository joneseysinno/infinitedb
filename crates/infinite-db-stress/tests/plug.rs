//! A few rounds of `stress plug`: power cuts, a crash before a power cut, and
//! an fsync that fails (D-050-98). Needs a C compiler for the shim.
#![cfg(target_os = "linux")]

use std::path::Path;
use std::process::Command;

#[test]
fn what_a_commit_promised_survives_a_power_cut() {
    let dir = tempfile::tempdir().unwrap();
    let shim = dir.path().join("plug.so");
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("scripts/plug.c");
    let built = Command::new("cc")
        .args(["-shared", "-fPIC", "-w", "-o"])
        .args([&shim, &source])
        .arg("-ldl")
        .status()
        .expect("a C compiler");
    assert!(built.success());
    let run = Command::new(env!("CARGO_BIN_EXE_stress"))
        .arg("plug")
        .arg(&shim)
        .arg("40")
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&run.stdout);
    assert!(run.status.success(), "{said}");
    // Commits were made, so the shim was in place and let some through.
    assert!(!said.contains(": 0 commits"), "{said}");
}
