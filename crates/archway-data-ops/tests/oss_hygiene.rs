mod common;

use std::fs;
use std::path::Path;

const PRIVATE_NAMES: [&str; 4] = [
    concat!("magic", "-story"),
    concat!("magic", "_story"),
    concat!("aai", "-data-prd-01"),
    concat!(".ts", ".net"),
];

fn check_tree(root: &Path) -> Vec<String> {
    let mut violations = Vec::new();
    let mut dirs = vec![root.to_owned()];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name();
            if dir == root && (name == ".git" || name == "target") {
                continue;
            }
            let path = entry.path();
            let kind = entry.file_type().unwrap();
            let content = if kind.is_file() {
                fs::read(&path).unwrap()
            } else if kind.is_symlink() {
                // Inspect the link itself without leaving the checkout or following cycles.
                fs::read_link(&path)
                    .unwrap()
                    .into_os_string()
                    .into_encoded_bytes()
            } else {
                Vec::new()
            };
            if PRIVATE_NAMES.iter().any(|pattern| {
                [name.as_encoded_bytes(), &content].iter().any(|bytes| {
                    bytes
                        .windows(pattern.len())
                        .any(|s| s.eq_ignore_ascii_case(pattern.as_bytes()))
                })
            }) {
                violations.push(path.strip_prefix(root).unwrap().display().to_string());
            }
            if kind.is_dir() {
                dirs.push(path);
            }
        }
    }
    violations.sort();
    violations
}

#[test]
fn public_tree_has_no_private_identifiers() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    assert_eq!(check_tree(&root), Vec::<String>::new());
}

#[test]
fn flags_private_filename() {
    let (_tmp, root) = common::temp_root();
    let name = format!("{}-test.txt", PRIVATE_NAMES[0]);
    fs::write(root.join(&name), []).unwrap();
    assert_eq!(check_tree(&root), [name]);
}

#[test]
fn flags_nested_content_case_insensitively() {
    let (_tmp, root) = common::temp_root();
    fs::create_dir_all(root.join("docs/nested")).unwrap();
    fs::write(
        root.join("docs/nested/file"),
        PRIVATE_NAMES[2].to_ascii_uppercase(),
    )
    .unwrap();
    assert_eq!(check_tree(&root), ["docs/nested/file"]);
}

#[test]
fn flags_tailnet_domain_in_root_dotfile() {
    let (_tmp, root) = common::temp_root();
    fs::write(root.join(".gitignore"), format!("host{}", PRIVATE_NAMES[3])).unwrap();
    assert_eq!(check_tree(&root), [".gitignore"]);
}

#[test]
fn skips_git_and_target_only_at_the_root() {
    let (_tmp, root) = common::temp_root();
    for name in ["target", ".git", "crates/target", "docs/.git"] {
        let path = root.join(name);
        fs::create_dir_all(&path).unwrap();
        fs::write(path.join("file"), PRIVATE_NAMES[1]).unwrap();
    }
    assert_eq!(check_tree(&root), ["crates/target/file", "docs/.git/file"]);
}

#[test]
fn accepts_clean_tree() {
    let (_tmp, root) = common::temp_root();
    fs::write(root.join("NOTICE"), "public project").unwrap();
    assert!(check_tree(&root).is_empty());
}
