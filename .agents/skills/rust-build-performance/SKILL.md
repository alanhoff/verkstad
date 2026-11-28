---
name: rust-build-performance
description: Diagnose slow Verkstad builds and measure local Cargo reuse after a source edit or configuration change.
---

# Measure Cargo reuse

From the repository root, run `./scripts/measure-build` in Bash. Pass a Git
revision as its sole argument to measure that commit. The script builds an
archived snapshot in a fresh temporary directory, leaving worktree edits and
build outputs intact. It fetches locked dependencies before the clock starts,
then builds offline with incremental compilation enabled and compiler wrappers
disabled.

1. Read the three wall times alongside Cargo’s output. Expect `Compiling verkstad`
   on the cold run, `Fresh verkstad` with unchanged inputs, and `Dirty verkstad`
   after the script edits the binary source. The edited run includes relinking.
2. The printed directory contains a JSON message stream and a verbose log for
   each stage. Check `fresh` in the bin’s `compiler-artifact` record for direct
   evidence of reuse. The expected sequence is `false`, `true`, `false`. Open
   the HTML timing reports at the paths Cargo prints to identify costly crates.
3. Compare several samples on each revision with the same CPU, available
   cores and memory, compiler, target, profile, flags, features and edit.
   For a fresh-worker cache, time restore and upload separately from the build
   and compare total wall time. Clean up the sample directories after inspection.

## Diagnose an unexpected rebuild

Enable fingerprint logging **on the build that reproduces the problem**.
Cargo includes the reason in that run’s output. The timing script already
captures it in each stage’s log.

```sh
CARGO_LOG=cargo::compiler::fingerprint=info cargo build -p verkstad --locked -v
```

Look for `stale: changed` or `fingerprint dirty`. Check the inputs Cargo names,
including build-script inputs, flags and feature selection. For an expensive
dependency, inspect its path with `cargo tree -i PACKAGE --locked` and compare
features with `cargo tree -e features --locked`. Use `cargo tree -d --locked`
to identify duplicate dependency versions.
