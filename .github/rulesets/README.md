# Repository rules, as files

The branch protection on `main` and the tag rule for releases are configured on
GitHub, which means they are a set of checkboxes nobody can review. These are
the same rules exported, so a change to them shows up in a diff like anything
else.

They are **documentation, not the source of truth** — GitHub is. Re-export after
changing anything:

```sh
gh api repos/emresimseeek/pg2osync/rulesets/21604644 \
  | jq 'del(.node_id, .created_at, .updated_at, .current_user_can_bypass, ._links, .id, .source, .source_type)' \
  > .github/rulesets/release-tags.json
gh api repos/emresimseeek/pg2osync/branches/main/protection \
  | jq '{
      allow_deletions: .allow_deletions.enabled,
      allow_force_pushes: .allow_force_pushes.enabled,
      allow_fork_syncing: .allow_fork_syncing.enabled,
      block_creations: .block_creations.enabled,
      enforce_admins: .enforce_admins.enabled,
      lock_branch: .lock_branch.enabled,
      required_conversation_resolution: .required_conversation_resolution.enabled,
      required_linear_history: .required_linear_history.enabled,
      required_pull_request_reviews: (.required_pull_request_reviews | del(.url)),
      required_signatures: .required_signatures.enabled,
      required_status_checks: {
        contexts: (.required_status_checks.contexts | sort),
        strict: .required_status_checks.strict
      }
    }' \
  > .github/rulesets/main-branch-protection.json
```

## What they say, and why

`main-branch-protection.json`

- **Every change arrives by pull request.** No direct pushes, and the nine
  required checks have to be green (`strict` is `false`, so a pull request does
  not have to be rebased onto `main` after unrelated merges; changes are
  verified together locally before merging). The **Docs** and **Audit**
  workflows are deliberately not required: both only run when the files they
  care about change, and a required check that never starts blocks the merge
  for ever.
- **Required checks:** `container image builds`, `e2e MySQL to OpenSearch`,
  `e2e PostgreSQL to OpenSearch`, `e2e PostgreSQL to pgvector`,
  `e2e several sources in one process`, `fmt + clippy + unit tests`,
  `helm chart lints`, `minimum supported Rust version`, and
  `the title is a conventional commit`.
- **The pull request title is a required check.** Merges are squash-only, so
  the title becomes the commit subject on `main`, and release-please reads that
  subject to pick the next version and write the changelog. A title that does
  not parse is a change that never shows up in a release.
- **Linear history.** A merge commit's subject is `Merge pull request #52 …`,
  which release-please cannot parse — it did exactly that once, and considered
  zero commits. Squash-only merges keep every commit on `main` a conventional
  one.
- **No force pushes and no deletion.** The history was rewritten once by force;
  after this it cannot be.
- **`enforce_admins` is true, the owner included.** If the owner can push
  straight to `main`, then "who changed this and what did it pass" has no
  reliable answer, and the pull request list stops being the history of the
  project. An emergency is still possible — turn the setting off, do the
  thing, turn it back on — and that leaves a trace, which is the point.
- **Approvals required: zero.** GitHub does not let anyone approve their own
  pull request, so a single-maintainer repository that demands one approval
  cannot merge at all. The gate here is the checks; the review is the
  maintainer reading their own diff.

`release-tags.json`

- **Only an admin can create, move or delete a `v*` tag.** A tag is what
  publishes binaries, container images and the Helm chart, so it is the one
  action that reaches the outside world — it belongs to whoever owns the
  release, not to CI and not to a contributor.

  release-please tags through `RELEASE_PLEASE_TOKEN`, a fine-grained token owned
  by an admin, which is what satisfies this rule — the Actions app cannot be
  given a bypass on a personal repository at all, and GitHub also refuses to
  start a workflow from an event its own `GITHUB_TOKEN` created, so a bot tag
  would publish nothing. `docs/releasing.md` has both traps written out.
