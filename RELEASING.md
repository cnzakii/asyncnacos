# Releasing

This applies only to maintainers preparing and publishing a release.

## Versions

The version is `__version__` in `src/asyncnacos/__init__.py`, and it does not
follow the Nacos versions. Before 1.0, the minor version rises for new or
incompatible behavior and the patch version for fixes.

## Prepare

Release from `main`, in a release pull request that:

1. sets `__version__`;
2. moves the `## [Unreleased]` changelog entries under a
   `## [X.Y.Z] - YYYY-MM-DD` section, dated in UTC.

That changelog section opens the GitHub release notes, so write it for users;
preview them with:

```console
python3 .github/scripts/release_notes.py X.Y.Z
```

The **Release** workflow builds and smoke-tests the distributions on the
release pull request, since it changes the version.

## Publish

After the pull request merges, wait for the CI run of the push to `main` to
pass, not only the pull request's checks, then tag the merge commit:

```console
git tag -a vX.Y.Z -m "vX.Y.Z"
git push origin vX.Y.Z
```

The **Release** workflow (`.github/workflows/release.yml`) checks that the
tag matches the version, is on `main`, and has a changelog section. It builds
the sdist and a wheel from it, smoke-tests the wheel, publishes both to PyPI
and creates the GitHub release from the changelog section.

Publishing uses PyPI Trusted Publishing from the `release` environment, which
accepts only `v*` tags and waits for a maintainer's approval; no token is
stored. Renaming the workflow file or the environment breaks publishing until
PyPI is updated.
