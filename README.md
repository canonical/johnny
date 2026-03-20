# Johnny

Johnny is some generic client, nothing special -- just your average johnny.

It is intended to be used by other charm test suites that need a simple
consumer of the following interfaces for testing purposes:

- `ceph` (`ceph-client`)
- `ceph-rgw-ready` (`ceph-rgw-client`)


## Behaviour

Johnny currently does three things:

1. requests a replicated Ceph pool when the broker becomes available
2. reports `blocked` with `RGW is not ready` until the related app sets
   `ready=true` on the `ceph-rgw-ready` relation
3. returns to `active` when the `ceph-rgw-ready` relation is removed

## Build locally

```bash
charmcraft pack
```

## Deploy from Charmhub

```bash
juju deploy johnny --channel edge
```

## Use a local artifact in another test suite

For local development, consumer repos can point their tests at a built charm:

```bash
export JOHNNY_CHARM=/path/to/johnny.charm
```

Or point at a local source checkout and let the consumer repo build it:

```bash
export JOHNNY_SOURCE=/path/to/johnny
```

## Publishing to Charmhub

A GitHub Actions release workflow publishes `johnny` to Charmhub on pushes to
`main` and via manual dispatch. It expects a repository secret named
`CHARMHUB_TOKEN` and releases to `latest/edge`.

Typical manual release flow:

```bash
charmcraft login
charmcraft pack
charmcraft upload *.charm
charmcraft release johnny --revision <revision> --channel latest/edge
```

## CI

GitHub Actions workflows are included to:

- validate that `charmcraft pack` continues to work for pull requests and pushes
- release `johnny` to Charmhub from `main`
