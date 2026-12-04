# How to Contribute

We'd love to accept your patches and contributions to this project. There are
just a few small guidelines you need to follow.

## Contributor License Agreement

Contributions to this project must be accompanied by a Contributor License
Agreement (CLA). You (or your employer) retain the copyright to your
contribution; this simply gives us permission to use and redistribute your
contributions as part of the project. Head over to
<https://cla.developers.google.com/> to see your current agreements on file or
to sign a new one.

You generally only need to submit a CLA once, so if you've already submitted one
(even if it was for a different project), you probably don't need to do it
again.

## Code Reviews

All submissions, including submissions by project members, require review. Pull
requests to `main` require at least one approving review from a
[`.github/CODEOWNERS`](.github/CODEOWNERS) maintainer and passing CI checks.
Consult [GitHub Help](https://help.github.com/articles/about-pull-requests/) for
more information on using pull requests.

## Pull Request & Commit Conventions

All pull request titles and commit messages must follow the
[Conventional Commits v1.0.0](https://www.conventionalcommits.org/en/v1.0.0/)
specification:

```text
<type>[optional scope][!]: <description>
```

- Use the tool directory as the scope for tool-specific changes (for example,
  `feat(firesync): add index-only sync mode` or
  `fix(test-infra): retry database teardown on conflict`).
- Omit the scope for repository-wide changes (for example, `docs: ...` or
  `ci: ...`).
- See [AGENTS.md](AGENTS.md) for repository layout, module boundaries, and
  local build/test commands.

## Issue Triage & Security Response

- **Weekly Issue Triage**: Maintainers review incoming GitHub issues weekly,
  apply tool and category labels (`bug`, `enhancement`, `documentation`,
  `firesync`, `test-infra`), request missing reproduction details, and track
  accepted work.
- **Security Vulnerability SLA**: Never report security vulnerabilities in
  public GitHub issues or pull requests. Submit reports through
  [SECURITY.md](SECURITY.md) (`https://bughunters.google.com/`). Maintainers
  target a **48-hour initial response SLA** for critical security
  vulnerabilities and coordinate fixes before public disclosure.

## Community Guidelines

This project follows
[Google's Open Source Community Guidelines](https://opensource.google/conduct/).
