# AGENTS.md (rust/, branch `multi-keyspace`)

This file exists only on branch `multi-keyspace` of `siddontang/tidb`. The root
`AGENTS.md` applies in full.

Before you change anything under `rust/` on this branch, read
`rust/docs/multi-keyspace/CONTRIBUTING.md`. In short:

- Take an issue with the label `multi-keyspace` before you start; one issue,
  one pull request to `multi-keyspace`.
- New code goes in new files; an upstream file gets only the call. Do not
  move, rename or reformat upstream code.
- Do not edit `rust/docs/parity/**`, `rust/docs/go-shape-refactors-execplan.md`
  or `rust/scripts/*.baseline`.
- Dependency changes and changes under `rust/third_party/tikv-client-rs` are
  pull requests of their own.
- What a tenant owns lives in its `KeyspaceRuntime`, not in a process static.
- Do not merge upstream into a work branch; upstream arrives through
  `multi-keyspace`.
