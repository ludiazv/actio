# actio-common internals

How this folder is organised and the rules to keep when changing it. `README.md` is the user guide.

## Layout

| Path | Responsibility |
| --- | --- |
| `run.mjs`, `lib/` | The scenario runner. |
| `adapters/<impl>.json` | How to build and start one implementation's echo agent and CLI. |
| `scenarios/<name>.yaml` | One scenario each, as data, with comments. |
| `vectors/<kind>/{valid,invalid}/` | The conformance vectors. The only copy in the repository. |
| `tools/check-vectors.mjs` | Checks the vectors against `../doc/schemas`. |
| `tools/sync-schemas.mjs` | Refreshes every implementation's schema copy from `../doc/schemas`. |

## Schemas: one source, checked copies

`../doc/schemas/` is the only source of the protocol schemas, and nothing here writes to it. Each
implementation keeps its own copy because it needs one at run time:

- `actio-go/internal/schema/` is embedded with `go:embed`, which refuses symbolic links, so it must be a
  real copy.
- `actio-py/src/actio/schemas/` is package data, read through `importlib.resources`.
- `actio-ts/src/generated/` is generated from the schemas by `npm run gen`.

`tools/sync-schemas.mjs` refreshes all three. Each implementation's own drift check fails when its
copy differs from `../doc/schemas`, so the copies stay identical.

## Adapter contract

(to be written with the runner)

## Scenario format

(to be written with the runner)

## Rules

- Every wait has a bound. A wait that runs out fails its step, by name.
- A scenario asserts only what every implementation prints or writes. A real difference between
  implementations is reported as a failure, never hidden by weakening the scenario.
- Names of scenarios and files describe what they test.
