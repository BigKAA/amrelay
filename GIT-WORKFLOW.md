# Git Workflow (GitHub Flow + Semver Tags)

## MANDATORY RULE

For any task that changes files in this project, always follow this workflow.

## Branch Structure

```txt
main                              <- the main branch, always deployable
 |- feature/...                  <- new functionality
 |- bugfix/...                   <- bug fixes
 |- docs/...                     <- documentation
 |- refactor/...                 <- refactoring
 |- test/...                     <- tests
 |- hotfix/...                   <- critical production fixes
```

- **`main`** is the only permanent branch. It is always stable and deployable.
- **Feature branches** are short-lived branches from `main`, merged back into `main`.
- **Releases** are git tags `vX.Y.Z` on `main`. CI builds the Docker image and creates a GitHub Release.

## Workflow

### 1. Before starting work

```bash
git checkout main
git pull origin main

# Create a feature branch from main
git checkout -b <type>/<short-description>
```

**Branch naming:**

- `feature/` - new functionality
- `bugfix/` - bug fixes
- `docs/` - documentation
- `refactor/` - refactoring without functional changes
- `test/` - adding or improving tests
- `hotfix/` - critical production fixes

**Examples:**

- `feature/fork-mode-dto`
- `docs/architecture-diagram`
- `bugfix/poller-false-resolved-ha`

### 2. Doing the work

- Make changes in the created branch
- Intermediate commits are allowed
- **Quick fixes** (typos, minor tweaks) can be committed directly to `main`

### 3. Commit message format (Conventional Commits)

```txt
<type>(<scope>): <subject>

[optional body]
```

**Types:**

- `feat` - new functionality
- `fix` - bug fix
- `docs` - documentation
- `style` - formatting
- `refactor` - refactoring
- `test` - tests
- `chore` - maintenance

**Examples:**

```txt
feat(dispatcher): deliver alert events to keep in classic mode
fix(poller): avoid false resolved alerts when one HA URL is down
docs(readme): describe fork mode configuration
build(docker): pin distroless base image
ci(workflow): run golangci-lint on pull requests
chore(repo): update changelog for 0.1.0
```

Every commit must be buildable and pass tests on its own. One logical change per commit.

### 4. Merging to main

For meaningful changes, open a pull request:

```bash
git push origin <branch-name>
gh pr create --base main
```

Code review happens in the PR. Merge to `main`, then delete the temporary branch:

```bash
git branch -d <branch-name>
git push origin --delete <branch-name>
```

### 5. Releasing - creating a tag

When enough functionality is collected for a release:

```bash
git checkout main
git pull origin main
git tag -a vX.Y.Z -m "Release vX.Y.Z"
git push origin vX.Y.Z
```

A release build then:

1. Builds the multi-arch image (`linux/amd64`, `linux/arm64`) with buildx
2. Pushes the image **only** to Yandex Container Registry:
   `cr.cloud.yandex.net/crpklna5l8v5m7c0ipst/amrelay:vX.Y.Z`
3. Creates a GitHub Release with release notes (Keep a Changelog format)

### 6. Supporting an old version (if needed)

To release a patch for an older version:

```bash
# Create a release branch from the tag
git checkout -b release/v0.1 v0.1.0

# Cherry-pick the needed fixes
git cherry-pick <commit-hash>

# Release the patch
git tag -a v0.1.1 -m "Release v0.1.1"
git push origin v0.1.1
```

## Important Rules

1. **`main` is always deployable** - do not merge broken code
2. **Short-lived branches** - merge as soon as possible
3. **Conventional Commits** - always use the correct format
4. **Delete branches after merge** - do not leave debris
5. **Releases via tags** - not via branches
6. **PRs for meaningful changes** - code review before merge
7. **Versioning**: semantic versioning `vX.Y.Z`; the CHANGELOG follows Keep a Changelog
8. **Images** are published only to Yandex Container Registry
