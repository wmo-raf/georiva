# Pull requests: evidence

When a change is visible on a page, publish the before/after evidence as a
[pull request artifact](https://docs.github.com/en/pull-requests/reference/pull-request-artifacts) and link it from the
PR's Evidence section. Otherwise, the PR description is enough.

- **Publish**: `gh pr-artifact publish <PR> --name "<name>" --body-file report.md --attach <file>`, with one `--attach`
  for each picture or video the report refers to. The command is an extension, `github/gh-pr-artifact`. If it is
  missing, ask before installing it; `gh pr edit <PR> --attach <file>` puts pictures in the description instead.
- **Update**: keep one artifact per subject. Publishing under the same name updates it, so do that after pushing a
  change to what the evidence shows.
- **Be exact**: say which commit each check ran on, and what was not checked. A phone emulated in a browser is not a
  real phone.
- **Keep it public-safe**: the repository is public, and so is the artifact. No credentials, private data or admin pages.
