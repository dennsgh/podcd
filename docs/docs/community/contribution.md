---
id: contribution
title: Contributing
---

## Building and testing

```bash
make build            # compile the binary into dist/
make test             # unit tests; also runs podman's Quadlet generator over rendered units
make test-e2e         # real podman, Quadlet, systemd and Vault on this machine (starts containers)
make test-e2e-docker  # docker runtime; uses the local daemon, or starts one in a privileged container
make lint             # golangci-lint
```

## Pull requests

The PR title is a [Conventional Commit](https://www.conventionalcommits.org/) line (`feat:`, `fix:`, `docs:`, `refactor:`, `test:`, `chore:`). It becomes the squash commit, or the commit's own subject does when the PR has one commit, and drives the release notes and version bump.

If the change breaks a config file or a repository layout, end a commit message with a `BREAKING CHANGE:` footer. The release reads only the footer, not a `!` after the type.

Use the [PR template](https://github.com/podcd/podcd/blob/main/.github/PULL_REQUEST_TEMPLATE.md).
