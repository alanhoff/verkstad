"""Validate a GitHub pull request's branch and incoming commit subjects."""

import json
import os
import re
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory


TYPE = r"(?:build|chore|ci|docs|feat|fix|perf|refactor|revert|style|test)"
SLUG = r"[a-z0-9]+(?:-[a-z0-9]+)*"
BRANCH = re.compile(rf"{TYPE}/{SLUG}")
SUBJECT = re.compile(rf"{TYPE}(?:\({SLUG}\))?!?: (.*)")
SHA = re.compile(r"[0-9a-f]{40}")


def git(directory, *args):
    return subprocess.check_output(["git", *args], cwd=directory)


def check_pull_request(event):
    number = event["number"]
    pull = event["pull_request"]
    branch = pull["head"]["ref"]
    head_sha = pull["head"]["sha"]
    base_sha = pull["base"]["sha"]
    if type(number) is not int or number < 1:
        raise ValueError("The event must include a positive pull request number.")
    if not SHA.fullmatch(head_sha) or not SHA.fullmatch(base_sha):
        raise ValueError("The event must include full base and head commit SHAs.")

    valid = BRANCH.fullmatch(branch) is not None
    if not valid:
        print(
            f"Invalid PR branch {branch!r}. Use <type>/<slug>, "
            "for example ci/7-semantic-pr-gate.",
            file=sys.stderr,
        )

    server = os.environ["GITHUB_SERVER_URL"]
    repository = os.environ["GITHUB_REPOSITORY"]
    head_ref = "refs/heads/pr-head"
    # GitHub publishes the PR head in the target repository, including for forks.
    with TemporaryDirectory(prefix="semantic-pr-") as directory:
        git(directory, "init", "--bare", "--quiet")
        git(
            directory,
            "fetch",
            "--quiet",
            "--no-tags",
            "--no-recurse-submodules",
            "--",
            f"{server}/{repository}",
            base_sha,
            f"refs/pull/{number}/head:{head_ref}",
        )
        fetched_head = git(directory, "rev-parse", "--verify", head_ref).decode().strip()
        if fetched_head != head_sha:
            raise ValueError("The fetched PR head differs from the event head SHA.")
        if git(directory, "rev-parse", "--is-shallow-repository").strip() != b"false":
            raise ValueError("The commit history is shallow.")

        history = git(directory, "rev-list", f"{base_sha}..{head_sha}", "--")
        commits = history.decode("ascii").splitlines()
        for sha in commits:
            commit = git(directory, "cat-file", "commit", sha)
            message = commit.partition(b"\n\n")[2]
            subject = message.partition(b"\n")[0].decode("utf-8", errors="replace")
            match = SUBJECT.fullmatch(subject)
            if not match or not match[1].strip():
                print(
                    f"Commit {sha} has an invalid subject. "
                    "Use a Conventional Commit such as fix(api): handle empty requests.",
                    file=sys.stderr,
                )
                valid = False

    if valid:
        print(f"Validated the PR branch and {len(commits)} incoming commit(s).")
    return 0 if valid else 1


def main():
    try:
        event_file = Path(os.environ["GITHUB_EVENT_PATH"])
        event = json.loads(event_file.read_text(encoding="utf-8"))
        return check_pull_request(event)
    except (KeyError, OSError, TypeError, ValueError, subprocess.CalledProcessError) as error:
        print(f"Could not validate PR metadata. {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
