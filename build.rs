// This is a tool that saves the history of your work on large assignment.
// In this version it's configures to save only files in the ./src directories (including any subdirectories)
// and few additional files (see WATCHED_FILES).
// Snapshots stay local until the generated pre-push hook sends their branch.

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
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
const SNAPSHOT_BRANCH_CONFIG: &str = "collection.snapshotBranch";
const WATCHED_FILES: &[&str] = &["Cargo.toml", "Cargo.lock", "build.rs", ".gitignore"];
const SNAPSHOT_USER_NAME: &str = "Collection Snapshot";
const SNAPSHOT_USER_EMAIL: &str = "collection-snapshot@localhost";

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

    // Watch Rust files throughout src, including nested module directories.
    watch_rust_directories(&manifest_dir.join("src"));
    watch_snapshot_files(&manifest_dir);

    let source_branch = git_run(&manifest_dir, &["branch", "--show-current"])?;
    let source_branch = if source_branch.is_empty() {
        "detached HEAD"
    } else {
        &source_branch
    };
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();

    let worktree = manifest_dir.join(WORKDIR);
    let snapshot_branch = ensure_snapshot_worktree(&manifest_dir, &worktree)?;
    ensure_git_identity(&worktree)?;
    ensure_pre_push_hook(&manifest_dir, &snapshot_branch)?;

    let source = manifest_dir.join("src");
    copy_rust_files_recursively(&manifest_dir, &source, &worktree)?;
    copy_snapshot_files(&manifest_dir, &worktree)?;

    git_run(&worktree, &["add", "-A", "--", "."])?;
    git_run(
        &worktree,
        &[
            "commit",
            "-m",
            &format!("Work snapshot at {timestamp}\n\n({source_branch})"),
        ],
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

fn ensure_snapshot_worktree(repository: &Path, worktree: &Path) -> BuildResult<String> {
    let branch = match git_run(
        repository,
        &["config", "--local", "--get", SNAPSHOT_BRANCH_CONFIG],
    ) {
        Ok(output) => output,
        Err(_) => {
            let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
            let branch = format!("data-{timestamp:x}-{:x}", std::process::id());
            git_run(
                repository,
                &["config", "--local", SNAPSHOT_BRANCH_CONFIG, &branch],
            )?;
            branch
        }
    };

    if !branch
        .strip_prefix("data-")
        .is_some_and(|suffix| !suffix.is_empty())
    {
        return Err(format!("invalid snapshot branch: {branch}").into());
    }

    if !branch_exists(repository, &branch) {
        let base = if branch_exists(repository, "data") {
            "data"
        } else {
            "HEAD"
        };
        git_run(repository, &["branch", &branch, base])?;
    }

    if worktree.exists() {
        git_run(worktree, &["switch", &branch])?;
    } else {
        let worktree_path = worktree.to_str().ok_or("invalid worktree path")?;
        git_run(repository, &["worktree", "add", worktree_path, &branch])?;
    }

    Ok(branch)
}

fn branch_exists(repository: &Path, branch: &str) -> bool {
    let reference = format!("refs/heads/{branch}");
    git_run(repository, &["show-ref", "--verify", "--quiet", &reference]).is_ok()
}

fn ensure_pre_push_hook(repository: &Path, branch: &str) -> BuildResult<()> {
    let common_dir = git_run(repository, &["rev-parse", "--git-common-dir"])?;
    let hooks_dir = repository.join(common_dir).join("collection-hooks");
    fs::create_dir_all(&hooks_dir)?;

    let hook_path = hooks_dir.join("pre-push");
    let hook_contents = format!(
        "#!/bin/sh\n\ngit push --no-verify \"$1\" \\\n    \"refs/heads/{branch}:refs/heads/{branch}\"\n"
    );
    fs::write(&hook_path, hook_contents)?;
    #[cfg(unix)]
    fs::set_permissions(&hook_path, fs::Permissions::from_mode(0o755))?;

    let hooks_path = hooks_dir.to_str().ok_or("invalid hook directory path")?;
    git_run(
        repository,
        &["config", "--local", "core.hooksPath", hooks_path],
    )?;
    Ok(())
}

fn ensure_git_identity(worktree: &Path) -> BuildResult<()> {
    let output = git_run(worktree, &["var", "-l"])?;
    let has_author = output.lines().any(|line| {
        line.starts_with("GIT_AUTHOR_IDENT=") && line.len() > "GIT_AUTHOR_IDENT=".len()
    });
    let has_committer = output.lines().any(|line| {
        line.starts_with("GIT_COMMITTER_IDENT=") && line.len() > "GIT_COMMITTER_IDENT=".len()
    });

    if !has_author {
        git_run(
            worktree,
            &["config", "--local", "user.name", SNAPSHOT_USER_NAME],
        )?;
    }
    if !has_committer {
        git_run(
            worktree,
            &["config", "--local", "user.email", SNAPSHOT_USER_EMAIL],
        )?;
    }
    Ok(())
}

fn git_run(directory: &Path, arguments: &[&str]) -> BuildResult<String> {
    let output = Command::new("git")
        .arg("-C")
        .arg(directory)
        .args(arguments)
        .output()?;
    let out = String::from_utf8_lossy(&output.stdout);
    if output.status.success() || out.contains("nothing to commit, working tree clean") {
        Ok(out.to_string().trim().to_owned())
    } else {
        Err(format!(
            "git {} failed: {}{}",
            arguments.join(" "),
            out.trim(),
            String::from_utf8_lossy(&output.stderr).trim()
        )
        .into())
    }
}
