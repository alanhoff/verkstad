---
name: github-delivery
description: Deliver repository changes for an issue. Branch, pull request, checks, review and merge through git and the github MCP server.
---
# GitHub delivery

- Branch: use the existing head branch for an issue that is already a pull request. For new changes use one branch per issue, named for it, such as `deb-12-add-export`, created from the requested base branch. Use the repository's default branch if neither the issue nor the brief specifies a base.
- Push with plain `git push`. Verkstad adds the credential on the way out.
- Pull request: update the existing pull request if it is the issue. Otherwise, open a pull request from the issue branch into the base through the `github` server. Include the issue identifier, a short summary and its checks.
- Checks and review: read check runs through the `github` server. Follow the repository's review requirements. Do not merge while a required check fails or is pending.
- Merge through the `github` server with the method the repository allows. Never bypass branch protection.
- After the merge, confirm the pull request shows as merged, then link it in a summary comment when the issue is separate and supports comments.
