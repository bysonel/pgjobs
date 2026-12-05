# Development rules

Work happens on a working branch and reaches `main` through a pull request. Merged changes are grouped into tagged versions.

## 1) Branches

```
main              merged code
feat/<topic>      new feature
fix/<topic>       bug fix
refactor/<topic>  structural change with the same behavior
chore/<topic>     docs, configuration, dependencies
```

- Do not commit or push to `main` directly. Changes land only through a merged pull request.
- Create each working branch from the latest `origin/main`.
- Keep one purpose per branch, and do not merge one working branch into another.
- Do not force push or rebase. If `main` has moved ahead and conflicts appear, merge `origin/main` into the working branch.

## 2) Commits

- Write the subject in English as one line that says what changed and why. File and function names are already in the diff.
- Split commits by logical unit.
- Do not commit `.env` files, keys, or tokens.
- Do not commit employer code, internal addresses, or customer names.
- Commit with an email address registered on the GitHub account. Commits from other addresses do not count toward the profile contribution graph.

## 3) Pull requests and merging

- Open one pull request per change.
- Title: one line that says what changes.
- Description: a summary of the change, the check results, and anything the deploy needs.
- Merge method: merge commit. Squash and rebase merging are disabled in the repository settings.
- The working branch is deleted automatically after the merge.

A squash merge would collapse the branch into a single commit, and the individual commits would be missing from `main`.

### Checks before merging

```sh
docker compose up -d --wait
npm test
```

GitHub Actions runs the same commands on every pull request. Merge only pull requests that pass.

## 4) Versions

```
MAJOR   the structure or data format is reworked
MINOR   at least one new feature
PATCH   fixes and small changes to existing features only
```

- Versions use the `vMAJOR.MINOR.PATCH` format.
- Tag the merge commit on `main` and publish a GitHub Release for each version.
- Do not change a version after it is tagged. Anything missed goes into the next version.
- Changes limited to docs, configuration, or refactoring do not get a new version.

## Language

Commit messages, pull requests, and documentation are written in English.
