# Releasing vev

Releases are cut by tagging: `git tag -s v0.X.Y -m v0.X.Y && git push origin v0.X.Y`.
`origin` is ermite (git.bnema.dev). Its `release` workflow cross-compiles
linux/amd64, linux/arm64 and darwin/arm64 (`CGO_ENABLED=0`), publishes the
release on git.bnema.dev with `checksums.txt`, then its `aur` job publishes
`vev-bin` and `vev-git` to the AUR. Prerelease tags (any tag with `-`, such as
`-rc.1`) skip the AUR. The GitHub mirror receives the tag but publishes
nothing.

The `aur` job runs `packaging/aur/publish.sh` in an Arch container: it builds
each package with `makepkg`, checks source checksums for every arch and that
the packaged `vev --version` matches `pkgver`, then pushes the PKGBUILD and
`.SRCINFO`. It needs the ermite secrets `AUR_SSH_PRIVATE_KEY`, `AUR_USERNAME`
and `AUR_EMAIL`.

## Checklist

1. main is green on ermite CI (`ermite run list vev`).
2. Tag and push. Watch: `ermite run list vev`, then `ermite run watch vev <n>`.
3. Verify the release: `ermite release view vev v0.X.Y` shows three archives,
   `checksums.txt` and the grouped changelog.
4. On Linux amd64, download the installer from the exact tag, inspect it,
   then run it for that same version:
   ```sh
   installer=$(mktemp)
   curl -fsSL https://git.bnema.dev/vev/raw/v0.X.Y/install.sh -o "$installer"
   less "$installer"
   VEV_VERSION=v0.X.Y sh "$installer"
   rm -f "$installer"
   ```
   Confirm `vev --version` prints `vev 0.X.Y (commit ..., built ...)`.
5. Stable tags only: confirm https://aur.archlinux.org/packages/vev-bin and
   https://aur.archlinux.org/packages/vev-git picked up the new version.

## If the release publishes but AUR fails

Do **not** delete or re-push the tag. The ermite release is the source of
truth; only an `aur` matrix job failed (a build or version check, or the
SSH push). Reproduce it locally without pushing:

```sh
DRY_RUN=1 packaging/aur/publish.sh vev-git packaging/aur/vev-git/PKGBUILD
```

Fix the cause, then rerun the failed jobs (`ermite run rerun vev <n>
--failed`). Publishing is idempotent: a package already up to date on the AUR
is left alone.

The `aur` job only starts after the release succeeds. If the release fails,
fix it and rerun; repair assets with
`ermite release upload vev v0.X.Y <files> --clobber` if needed.

## Version stamping

`vev --version` reads `internal/app.{version,commit,date}`, stamped via
ldflags in `.goreleaser.yaml`. Local builds report `0.1.0-dev`.
