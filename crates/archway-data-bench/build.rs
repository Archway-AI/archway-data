#![forbid(unsafe_code)]

use std::{env, path::Path, process::Command};

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git")
        .args(["--no-optional-locks", "-C", "../.."])
        .args(args)
        .output()
        .ok()?;
    output.status.success().then_some(())?;
    Some(String::from_utf8(output.stdout).ok()?.trim().to_owned())
}

fn valid_sha(value: &str) -> bool {
    value.len() == 40 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

fn main() {
    println!("cargo:rerun-if-env-changed=ARCHWAY_GIT_SHA");
    let mut commit = env::var("ARCHWAY_GIT_SHA").ok().filter(|s| valid_sha(s));
    let mut dirty = "unknown";
    if Path::new("../../.git").exists() {
        let branch = git(&["symbolic-ref", "-q", "HEAD"]);
        for name in ["HEAD", "index", "packed-refs"]
            .into_iter()
            .chain(branch.as_deref())
        {
            if let Some(path) = git(&["rev-parse", "--git-path", name]) {
                let path = Path::new("../..").join(path);
                if path.exists() {
                    println!("cargo:rerun-if-changed={}", path.display());
                }
            }
        }
        if let Some(paths) = git(&["ls-tree", "--name-only", "HEAD"]) {
            for path in paths.lines() {
                println!("cargo:rerun-if-changed=../../{path}");
            }
        }
        commit =
            commit.or_else(|| git(&["rev-parse", "--verify", "HEAD"]).filter(|s| valid_sha(s)));
        if let Some(status) = git(&["status", "--porcelain", "--untracked-files=normal"]) {
            dirty = if status.is_empty() { "false" } else { "true" };
        }
    }
    println!(
        "cargo:rustc-env=ARCHWAY_BENCH_GIT_COMMIT={}",
        commit.as_deref().unwrap_or("unknown")
    );
    println!("cargo:rustc-env=ARCHWAY_BENCH_GIT_DIRTY={dirty}");
}
