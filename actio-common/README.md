# actio-common

Shared test assets of the three Actio implementations (`actio-py`, `actio-ts`, `actio-go`):

- **Conformance vectors** (`vectors/`): one set of valid and invalid protocol files, used by every
  implementation's vectors runner.
- **Schema sync** (`tools/sync-schemas.mjs`): refreshes each implementation's copy of `../doc/schemas`.
- **Scenario matrix** (`run.mjs`, `scenarios/`, `adapters/`): runs every scenario between every pair of
  implementations, each against itself and the others, and records the commit of each one.

This folder is not a library and is not published.

## Requirements

Node 22 or later, and `npm ci` here. For the matrix also: `npm ci` in `../actio-ts`, `uv` for
`../actio-py`, and `go` for `../actio-go`.

## Use

(to be written with the runner)
