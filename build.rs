// This is a tool that saves the history of your work on large assignment.
// In this version it's configures to save only files in the ./src directories (including any subdirectories)
// and few additional files (see WATCHED_FILES).
// This script does not push any changes to upstream.
// For more details on the purpose of this collection, see organizational lesson - No LLMs section

use std::{
    env,
    error::Error,
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::Command,
    time::{SystemTime, UNIX_EPOCH},
};

type BuildResult<T> = Result<T, Box<dyn Error>>;
const WORKDIR: &str = "target/work-snapshots";
const WATCHED_FILES: &[&str] = &["Cargo.toml", "Cargo.lock", "build.rs", ".gitignore"];

fn main() {
    if let Err(error) = run() {
        if let Ok(mut log) = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open("./log")
        {
            let _ = writeln!(log, "{error}");
        }
        eprintln!("collection build script warning: {error}");
    }
}

fn run() -> BuildResult<()> {
    let manifest_dir =
        PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").ok_or("CARGO_MANIFEST_DIR must be set")?);

    git_run(&manifest_dir, &["config", "core.hooksPath", ".githooks"])?;
    // Watch Rust files throughout src, including nested module directories.
    watch_rust_directories(&manifest_dir.join("src"));
    watch_snapshot_files(&manifest_dir);

    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();

    let worktree = manifest_dir.join(WORKDIR);
    ensure_data_worktree(&manifest_dir, &worktree)?;

    let source = manifest_dir.join("src");
    copy_rust_files_recursively(&source, &source, &worktree)?;
    copy_snapshot_files(&manifest_dir, &worktree)?;

    git_run(&worktree, &["add", "-A", "--", "."])?;
    git_run(
        &worktree,
        &["commit", "-m", &format!("Work snapshot at {timestamp}")],
    )?;

    Ok(())
}

fn copy_snapshot_files(source_root: &Path, destination_root: &Path) -> BuildResult<()> {
    for name in WATCHED_FILES {
        let source = source_root.join(name);
        if source.is_file() {
            fs::copy(&source, destination_root.join(name))?;
        }
    }
    Ok(())
}

fn watch_snapshot_files(directory: &Path) {
    for name in WATCHED_FILES {
        println!("cargo:rerun-if-changed={}", directory.join(name).display());
    }
}

fn copy_rust_files_recursively(
    source_root: &Path,
    source_directory: &Path,
    destination_root: &Path,
) -> BuildResult<()> {
    for entry in fs::read_dir(source_directory)? {
        let path = entry?.path();
        if path.is_dir() {
            copy_rust_files_recursively(source_root, &path, destination_root)?;
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            let relative_path = path
                .strip_prefix(source_root)
                .map_err(|_| "source path is outside source directory")?;
            let destination = destination_root.join(relative_path);
            if let Some(parent) = destination.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::copy(path, destination)?;
        }
    }
    Ok(())
}

fn watch_rust_directories(directory: &Path) {
    let Ok(entries) = fs::read_dir(directory) else {
        return;
    };

    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            watch_rust_directories(&path);
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            println!("cargo:rerun-if-changed={}", path.display());
        }
    }
}

fn ensure_data_worktree(repository: &Path, worktree: &Path) -> BuildResult<()> {
    if worktree.exists() {
        // We assume that if directory is present, we are already checked out
        return Ok(());
    }

    let worktree_path = worktree.to_str().ok_or("invalid worktree path")?;

    // Check out to branch, and create if we had an error (ex. branch not exists)
    if git_run(repository, &["worktree", "add", worktree_path, "data"]).is_err() {
        git_run(
            repository,
            &["worktree", "add", "-b", "data", worktree_path],
        )?;
    }

    Ok(())
}

fn git_run(directory: &Path, arguments: &[&str]) -> BuildResult<()> {
    let output = Command::new("git")
        .arg("-C")
        .arg(directory)
        .args(arguments)
        .output()?;
    if !output.status.success() {
        let out = String::from_utf8_lossy(&output.stdout);
        if out.contains("nothing to commit, working tree clean") {
            return Ok(());
        }
        return Err(format!(
            "git {} failed: {}{}",
            arguments.join(" "),
            out.trim(),
            String::from_utf8_lossy(&output.stderr).trim()
        )
        .into());
    }
    Ok(())
}
