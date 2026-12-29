# Publishing Hybrid

All six crates share one version. A push, a tag or a GitHub Release never publishes to crates.io. The maintainer runs [Publish Hybrid to crates.io](https://github.com/DmitryGolitsyn/hybrid/actions/workflows/publish.yml) manually.

## Prepare a version

1. Set the version in the workspace and every package that declares its own version. Pin internal dependencies to the same exact version. Update the lockfile, examples, README and change log together.
2. Review the changes, land them on `main` and wait for the **Rust** workflow to pass on that exact commit.
3. Copy the full SHA from GitHub or run `git rev-parse origin/main` after fetching. In **Run workflow**, choose `main`, select `check`, enter the version without a leading `v` and paste the SHA. This checks metadata and packages the workspace without requesting a publishing token.

## Publish after review

Run the same workflow with `publish`, the reviewed version and the same SHA. GitHub checks the Rust CI result and Cargo runs a dry run. The **release** environment requires a manual review before the publishing job starts. Verify the commit and version in **Review deployments**. If main has moved, review the new commit and start again.

The publishing job exchanges its GitHub OIDC identity for a short-lived crates.io token. No personal token needs to be pasted into the workflow or saved as a repository secret. After publishing, check the version and checksum of each crate, run the examples in a clean project, and check docs.rs. Tag the exact published commit. If only some crates are published, reconcile the registry before retrying. Never replace an existing version with different contents.

## Trust configuration

Each package needs its own GitHub trusted publisher in **Settings → Trusted Publishing** on crates.io. The values must match the workflow.

| Field | Value |
|---|---|
| Repository owner | `DmitryGolitsyn` |
| Repository | `hybrid` |
| Workflow filename | `publish.yml` |
| Environment | `release` |

Configure `hybrid-core`, `hybrid-runtime`, `hybrid`, `hybrid-host`, `hybrid-postgres` and `hybrid-recording`.

Changing the workflow filename, environment or repository requires a corresponding review of all six trusted publishers. A green check-only run verifies packaging. It does not exchange an OIDC token or test registry permissions.

[crates.io Trusted Publishing](https://crates.io/docs/trusted-publishing/) · [GitHub environments](https://docs.github.com/en/actions/how-tos/deploy/configure-and-manage-deployments/review-deployments)
