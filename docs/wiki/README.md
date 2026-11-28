# ferment's experiment workflow

These pages describe how to use `ferment.flow` and `ferment.lab` to run
experiments on fermenters. A fermenter is a VM that ferment stands a whole
software stack up on, with checkpoints, a clock you control, and outbound
calls that are answered from recordings or fail closed.

The running example throughout is **checking a rewrite against the system it
replaces**:

- The *reference* is the original stack: several Python services behind a
  gateway, a document store of reference data, and models loaded at startup.
  It builds and runs only on x86_64 Linux.
- The *candidate* is the rewrite. It runs anywhere.
- Both are stood up whole, walked through the same trial, and sent the same
  requests. The experiment asserts their answers are the same wherever
  sameness is meaningful, and states some other property wherever it isn't
  (a search bounded by wall-clock time, for instance).

## Pages

Read them in this order the first time.

1. [The workflow](workflow.md): what happens from writing an experiment to reading its verdict.
2. [Stacks](stacks.md): the code an arm runs, pinned, and how it gets built and deployed.
3. [Stages](stages.md): typed steps with checkpoints, fingerprints and handoffs.
4. [Flows and milestones](flows-and-milestones.md): the trial every arm walks through, and where it's observed.
5. [Experiment structures](experiments.md): arms, sweeps, givens and params, and how the parts fit.
6. [Predictions](predictions.md): what you claim before the run, and how it's judged.
7. [Lenses](lenses.md): how a run is read, and what "the same" means.
8. [Outside the stack](outside.md): recorded answers, preimages and fakes.
9. [Needs and requirements](needs-and-requirements.md): what an experiment wants from outside, checked before it starts.
10. [Long steps](steps.md): work that runs as DAGs in the control VM's Airflow.
11. [Across fermenters](across-fermenters.md): placing arms on different machines, and reusing results.
12. [Pages](pages.md): the HTML report.
13. [Your project](your-project.md): what a consumer of ferment provides.

## Words

| Word | Meaning |
|---|---|
| fermenter | A VM, or a pair of VMs (control and workload), that runs one stack under ferment's server |
| stack | The services an arm builds and runs, every repo pinned to a commit |
| stage | One step of a trial: a typed function whose result can be checkpointed and reused |
| handoff | A stage result that also marks a workload state that later stages start from |
| flow | A recipe for one trial, as a frozen dataclass whose fields are everything the run depends on |
| milestone | A named point the flow reaches, where lenses are read and snapshots may be taken |
| lens | A way of reading the workload as sorted (key, value) entries, hashed |
| arm | One flow value in an experiment. Arms differ in what the experiment varies |
| trail | What each lens saw at each milestone of one arm, as hashes |
| prediction | A claim about how the arms' trails relate, judged after the run |

The module docstrings are the reference for every name used here. These pages
explain how the names fit together. [../lab-and-flow.md](../lab-and-flow.md)
says where the code came from, and how a project still on its own copy moves
onto it.
