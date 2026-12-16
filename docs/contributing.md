# How to contribute

We welcome patches and contributions to this project. This page says what a contribution needs.

## Before you begin

### Sign the Contributor License Agreement

Contributions to this project must be accompanied by a
[Contributor License Agreement](https://cla.developers.google.com/about) (CLA). You (or your
employer) retain the copyright to your contribution; the CLA gives us permission to use and
redistribute your contributions as part of the project.

If you or your current employer have already signed the Google CLA (even if it was for a different
project), you probably do not need to do it again. Visit <https://cla.developers.google.com/> to see
your current agreements or to sign a new one. The `cla/google` check on each pull request reports
the result.

### Review the community guidelines

This project follows
[Google's Open Source Community Guidelines](https://opensource.google/conduct/) and the
[Code of Conduct](../CODE_OF_CONDUCT.md).

## Contribution process

- Search the open issues and pull requests first. Open an issue for a change that needs a design
  discussion.
- Follow the rules in [AGENTS.md](../AGENTS.md): one change per pull request, acceptance criteria
  for a behavior change, and the pull request template.
- Run the checks before you push. [docs/dev/local-ci.md](./dev/local-ci.md) lists the `make`
  targets, and [docs/dev/code-layout.md](./dev/code-layout.md) shows where code goes.
- All submissions, including submissions by project members, require review. We use GitHub pull
  requests for this purpose, and a pull request needs one approval and green required checks before
  a maintainer squash-merges it.

## Security issues

Do not open a public issue for a vulnerability. Follow [SECURITY.md](../SECURITY.md).
