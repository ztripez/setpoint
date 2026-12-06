// @locus component: setpoint.git

use std::{
    collections::BTreeMap,
    fs,
    io::Write,
    path::Path,
    process::{Command, Output, Stdio},
};

use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;
use setpoint::Resource;
use sha2::{Digest, Sha256};

use crate::{GitOutput, Prepared, Target};

const FETCHED: &str = "refs/setpoint/fetched";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    files: BTreeMap<String, String>,
}

pub(super) enum Plan {
    Conflict(String),
    Published(String),
    Push(Prepared),
}

pub(super) fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

pub(super) fn valid_path(path: &str) -> bool {
    path.split('/').all(|part| {
        !matches!(part, "" | "." | "..")
            && !part.eq_ignore_ascii_case(".git")
            && part
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
    })
}

pub(super) fn validate_branch(branch: &str) -> Result<()> {
    ensure!(
        !branch.is_empty() && !branch.starts_with('-'),
        "invalid branch"
    );
    checked(
        command(None)
            .args(["check-ref-format", &format!("refs/heads/{branch}")])
            .output()?,
        "check branch",
    )?;
    Ok(())
}

pub(super) fn prepare(target: &Target, output: &Resource<GitOutput>) -> Result<Plan> {
    let repo = Repo(target);
    if !target.git_directory.join("HEAD").is_file() {
        checked(
            command(None)
                .args(["init", "--bare", "--template=", "--"])
                .arg(&target.git_directory)
                .output()?,
            "initialize private Git repository",
        )?;
    }
    let head = repo.fetch()?;
    let prior = output.status.data.prepared.as_ref();
    if let Some(prepared) = prior {
        if repo.ancestor(&prepared.commit, &head)? {
            return Ok(Plan::Published(prepared.commit.clone()));
        }
        if prepared.parent == head && repo.has_commit(&prepared.commit)? {
            return Ok(Plan::Push(prepared.clone()));
        }
    }

    let dest = &output.spec.destination;
    for (offset, _) in dest.match_indices('/') {
        let ancestor = &dest[..offset];
        if let Some((kind, _)) = repo.entry(&head, ancestor)?
            && kind != "tree"
        {
            return Ok(Plan::Conflict(format!(
                "destination {dest} is blocked by {kind} at {ancestor} in {head}"
            )));
        }
    }
    let tree = repo.artifact_tree(&output.spec)?;
    if let Some((kind, object)) = repo.entry(&head, dest)? {
        if kind == "tree" && object == tree {
            let commit = repo.run(&[
                "log",
                "-1",
                "--no-show-signature",
                "--format=%H",
                &head,
                "--",
                dest,
            ])?;
            ensure!(
                !commit.is_empty(),
                "cannot identify existing publication in {head}"
            );
            return Ok(Plan::Published(commit));
        }
        return Ok(Plan::Conflict(format!(
            "destination {dest} already contains different content in {head}"
        )));
    }

    repo.run(&["read-tree", &head])?;
    repo.run(&["read-tree", "-i", &format!("--prefix={dest}/"), &tree])?;
    let root = repo.run(&["write-tree"])?;
    let timestamp = format!("{} +0000", output.metadata.created_at.timestamp());
    let commit = checked(
        repo.command()
            .args([
                "commit-tree",
                &root,
                "-p",
                &head,
                "--no-gpg-sign",
                "-m",
                &output.spec.commit_message,
            ])
            .env("GIT_AUTHOR_NAME", "Setpoint")
            .env("GIT_COMMITTER_NAME", "Setpoint")
            .env("GIT_AUTHOR_EMAIL", "setpoint@localhost")
            .env("GIT_COMMITTER_EMAIL", "setpoint@localhost")
            .env("GIT_AUTHOR_DATE", &timestamp)
            .env("GIT_COMMITTER_DATE", &timestamp)
            .output()?,
        "prepare commit",
    )?;
    if let Some(prepared) = prior
        && prepared.parent == head
    {
        ensure!(
            commit == prepared.commit,
            "reconstructed Git commit differs from journal"
        );
    }
    Ok(Plan::Push(Prepared {
        spec: output.spec.clone(),
        remote: target.remote.clone(),
        parent: head,
        commit,
    }))
}

pub(super) fn push(target: &Target, commit: &str) -> Result<String> {
    let repo = Repo(target);
    let branch = &target.branch;
    let push_result = repo.run(&[
        "push",
        "--",
        &target.remote,
        &format!("{commit}:refs/heads/{branch}"),
    ]);
    // The receive side can advance the branch even if the client loses its reply.
    // Always try to confirm against the branch before reporting the push error.
    let confirmed = repo.fetch().and_then(|head| repo.ancestor(commit, &head));
    if matches!(confirmed, Ok(true)) {
        return Ok(commit.to_owned());
    }
    push_result?;
    ensure!(
        confirmed?,
        "pushed commit {commit} is missing from remote branch {branch}"
    );
    Ok(commit.to_owned())
}

struct Repo<'a>(&'a Target);

impl Repo<'_> {
    fn command(&self) -> Command {
        command(Some(&self.0.git_directory))
    }

    fn run(&self, args: &[&str]) -> Result<String> {
        checked(self.command().args(args).output()?, args[0])
    }

    fn fetch(&self) -> Result<String> {
        let refspec = format!("+refs/heads/{}:{FETCHED}", self.0.branch);
        self.run(&["fetch", "--no-tags", "--", &self.0.remote, &refspec])?;
        self.run(&["rev-parse", "--verify", FETCHED])
    }

    fn has_commit(&self, commit: &str) -> Result<bool> {
        let result = self.command().args(["cat-file", "-t", commit]).output()?;
        if result.status.code() == Some(128) && !result.status.success() {
            return Ok(false);
        }
        Ok(checked(result, "check prepared object")? == "commit")
    }

    fn ancestor(&self, commit: &str, head: &str) -> Result<bool> {
        if !self.has_commit(commit)? {
            return Ok(false);
        }
        let result = self
            .command()
            .args(["merge-base", "--is-ancestor", commit, head])
            .output()?;
        if result.status.code() == Some(1) {
            return Ok(false);
        }
        checked(result, "check remote ancestry")?;
        Ok(true)
    }

    fn entry(&self, head: &str, path: &str) -> Result<Option<(String, String)>> {
        let entry = self.run(&["ls-tree", head, "--", path])?;
        if entry.is_empty() {
            return Ok(None);
        }
        let (header, _) = entry.split_once('\t').context("invalid Git tree entry")?;
        let (_, object) = header.split_once(' ').context("missing Git tree mode")?;
        let (kind, id) = object.split_once(' ').context("missing Git object ID")?;
        Ok(Some((kind.to_owned(), id.to_owned())))
    }

    fn artifact_tree(&self, spec: &GitOutput) -> Result<String> {
        let manifest_id = spec
            .manifest
            .strip_prefix("sha256:")
            .context("missing manifest digest")?;
        let manifest: Manifest = serde_json::from_slice(&self.read_artifact(manifest_id)?)
            .context("decode Git artifact manifest")?;
        ensure!(!manifest.files.is_empty(), "Git artifact manifest is empty");
        self.run(&["read-tree", "--empty"])?;
        for (path, sha) in manifest.files {
            ensure!(valid_path(&path), "invalid manifest path {path:?}");
            let bytes = self.read_artifact(&sha)?;
            let blob = self.hash_blob(&bytes)?;
            self.run(&[
                "update-index",
                "--add",
                "--cacheinfo",
                &format!("100644,{blob},{path}"),
            ])?;
        }
        self.run(&["write-tree"])
    }

    fn read_artifact(&self, digest: &str) -> Result<Vec<u8>> {
        ensure!(valid_digest(digest), "invalid manifest artifact digest");
        let bytes = fs::read(self.0.artifacts.join(digest))
            .with_context(|| format!("read artifact sha256:{digest}"))?;
        ensure!(
            format!("{:x}", Sha256::digest(&bytes)) == digest,
            "artifact sha256:{digest} failed verification"
        );
        Ok(bytes)
    }

    fn hash_blob(&self, bytes: &[u8]) -> Result<String> {
        let mut child = self
            .command()
            .args(["hash-object", "-w", "--no-filters", "--stdin"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let input = child
            .stdin
            .take()
            .context("missing Git blob stdin")?
            .write_all(bytes);
        let object = checked(child.wait_with_output()?, "write artifact blob")?;
        input?;
        Ok(object)
    }
}

fn command(directory: Option<&Path>) -> Command {
    let mut command = Command::new("git");
    for name in [
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_COMMON_DIR",
        "GIT_INDEX_FILE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_NAMESPACE",
    ] {
        command.env_remove(name);
    }
    command.env("GIT_TERMINAL_PROMPT", "0").env("LC_ALL", "C");
    command.args([
        "--no-replace-objects",
        "-c",
        "core.hooksPath=/dev/null",
        "-c",
        "gc.auto=0",
        "-c",
        "maintenance.auto=false",
        "-c",
        "i18n.commitEncoding=UTF-8",
    ]);
    if let Some(path) = directory {
        command.arg("--git-dir").arg(path);
    }
    command
}

fn checked(result: Output, operation: &str) -> Result<String> {
    if !result.status.success() {
        bail!(
            "git {operation} failed ({}): {}",
            result.status,
            String::from_utf8_lossy(&result.stderr).trim()
        );
    }
    Ok(String::from_utf8(result.stdout)?.trim_end().to_owned())
}
