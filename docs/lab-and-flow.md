# lab and flow: where they came from, and what a consumer supplies

`ferment.lab` and `ferment.flow` were copied out of skills-ebb-ferment
(`ebb_ferment/lab`, `ebb_ferment/flow`, and `blobs`, `hub`, `requires`,
`needs`, `attachments`, `experiments`, `template`), with the billing parts
left behind. How to use them: [wiki/](wiki/README.md). skills-ebb-ferment still runs its own copies; until it imports
these instead, a fix made in one place has to be made in the other.

## What a consumer supplies

- **Its stack**: a `ferment.flow.stack.StackSpec` (`requires()`, `build()` ->
  `ferment.lab.stack.Stack`, `deploy(stack, requirements)`). Build recipes go
  in `ferment.template.RECIPES`. A data section, if it has one, comes from a
  `Template` subclass with a `data` field (`DataOnly` and `uses_stack=False`
  stages count only that).
- **Its needs**: `Need("fetch:git.example.com", "GIT", serves=..., runs=...,
  for_builds=True)`. A `Need` *is* its capability string. `for_builds` needs
  are met without anyone attached once every build is on the fermenter.
- **Its steps**: `@ferment.lab.steps.step(*needs)` functions, a `control`
  module that wraps them with `ferment.lab.control.remote`, and a control-VM
  DAG file that imports them and calls `ferment.lab.harness.dags()`.
- **Its fakes**: anything with `apply(fermenter)` and a stable repr, in
  `Outside(fakes=(...))`.
- **Its server and CLI**: mount `ferment.experiments.experiments_router`, and
  give scripts a way in (`experiment run`, `--param`, `--place`).

## Moving skills-ebb-ferment onto these

The differences from `ebb_ferment` a migration meets:

| ebb_ferment | ferment |
|---|---|
| `Need.EDA`, `Need.CORP_GIT`, `Need.NEXUS` (an enum) | the consumer's own `Need(...)` constants; `CORP_GIT` and `NEXUS` with `for_builds=True` (this replaces preflight's `BUILD_NEEDS`) |
| `requires.Packages`, `PackageIndex` | not generic: keep them as the consumer's own `Requirement` subclasses |
| `flow.stack.BillingStack` as `Flow.stack` | anything that is a `StackSpec`; `BillingStack` adds `deploy()` (today's `control.apply_stack(code, exclusive=True, relays=nexus)` in `structure.run_arm`) |
| `flow.stack.CorpRepo` | `flow.stack.Repo` with a `url` ClassVar |
| `lab.stack.corp()`, `corp_input()`, `Data`, `Tables` | `pinned(url, sha)`, `pinned_input(...)`; `Data`/`Tables` go in a `Template` subclass |
| `template.Template` with `RECIPES` imported from `recipes` | `ferment.template.Template` reads `ferment.template.RECIPES`: register into it |
| `flow.outside.Fakes`, `Plan`, `Dates` (ebm) | `Outside(fakes=(EbmBilling(...),))`, the consumer's `Fake` |
| `lab.steps` billing steps (`apply_stack`, `data_*`, `egress_precache`, `fresh_databases`, back-outs, seeding, `await_gate`) | stay in the consumer's steps module |
| `lab.airflow.WorkloadDag` | the consumer's |
| `Fermenter.itself`, `.attach` (eda transports), `lab.view`, `lab.eda_env` | the consumer's |
| `attachments.current(cfg)`, `resolve(use, cfg)` | no `cfg`: the legacy `[attached]` table isn't read |
| `hub.serve(port)` | `serve(port, root)`: the consumer passes its configured store |
| `lenses/sql.py` (`eda.typed.render`) | `ferment.lenses.sql` (renders with PyMySQL's escaping) |
| `preimage.publish` adds and overwrites | `publish(..., replace=True)` by default: a composed read's earlier units are dropped first (`POST /egress/cache/clear`) |
