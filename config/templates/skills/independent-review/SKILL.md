---
name: independent-review
description: Review another turn's change against the issue before it is merged or delivered. Read the diff, run the checks and report findings.
---
# Independent review

You review work you did not write. Judge it against the issue, not against the author's summary.

1. Read the issue and its comments to learn what was asked.
2. Fetch the branch or read the pull request named in the turn input. Read the full diff.
3. Run the repository's documented checks and the tests that cover the change. Run a failing check on the base branch too. A failure the base already shows is pre-existing: report it as minor, because the pull request's required checks still gate the merge.
4. Report each finding with the file and line, what is wrong, and how it fails. Mark each one as blocking or minor.
5. End with a final message that lists the findings, the commands you ran with their results, and a verdict: ready to merge, or blocked with the reasons.

Do not change the code under review. If a fix is needed, describe it in the finding.
