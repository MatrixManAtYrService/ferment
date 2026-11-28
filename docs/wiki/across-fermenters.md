# Across fermenters

An arm runs on one fermenter, from start to finish. Different arms of one
experiment can run on different fermenters: the x86_64-only reference on a
fermenter hosted on an amd64 machine, the candidate on one hosted on a
laptop, both at once. A fermenter's VMs take their host's architecture.

## Placement

The script is sent to a **home** fermenter, which runs every arm not placed
elsewhere and compares them all at the end. Your project's CLI turns a
placement such as `--place reference=amd64-box` into two runs of the same
script:

- on the home fermenter, `{"skip": ["reference"]}`;
- on `amd64-box`, `{"run": ["reference"], "compare": false}`.

That map is the run's `arms` (`ferment.flow.structure.Placement`). No arm
waits for another. The home fermenter compares once it can read every
trail.

## How one fermenter reads another's results

Results are kept **by the hash of what made them**, not by where they ran:

- **Blobs** (`ferment.blobs`) are named by the sha256 of their bytes. A
  lens reading is a blob, so is a reference data export, so is a page's data.
  A ref names the same bytes on every machine.
- **Claims** record that "computing `key` gave this". An arm's trail is a
  claim under the arm's key, which is a hash of its fingerprint: its flow's
  code, its fields, and its stack's commits.

A fermenter that lacks a blob or a claim asks the **hub**. The hub is one
process per attaching machine (`ferment.hub`), and each attach carries a
port to it from the fermenter's VM. The hub looks in its own machine's store
(blobs you've *pinned* there, on an external drive, say) and then asks every
other fermenter that machine is attached to. So two fermenters see each
other's results when one machine is attached to both, or when they share a
shelf. A blob pinned on the hub's machine stays readable after the
fermenter that made it is gone.

## Reuse

Before running an arm, a fermenter looks for a complete trail under its
key. If one exists anywhere reachable, the arm isn't run, and the report
says where it ran. For a rewrite this means:

- **The reference runs once per reference commit.** Re-running the
  experiment against each new candidate commit runs only the candidate arms.
  The amd64 fermenter (or a shelf it shares with the others) still has to be
  reachable, because that's where the reference's trail is claimed. The hub
  pins blobs (the readings) but not claims yet, so a reference trail that
  outlives its fermenter is a gap still to fill.
- **Changing anything the reference depends on runs it again**: its flow
  code, a field, a commit. Editing the candidate's stack doesn't.
- `reuse=False` on the structure forces every arm to run.

## The data both arms start from

Checkpoints are local to a fermenter, so arms on two machines can't share
one. They share inputs instead:

- **The data as a blob.** Export the reference data once, keep it by its
  hash (`ferment.lab.store.keep`), and make it a flow field (`data: Ref`)
  with a `Blob` requirement. Each fermenter fetches it through the hub and
  loads it.
- **The loader keyed by its own stack.** The loading stage takes the
  loader's stack as an argument and ignores the arm's
  ([stages.md](stages.md#made-with-one-stack-run-on-another)). Each
  fermenter makes the same seeded state from the same blob with the same
  code, and checkpoints it for its later arms.

A `seeded` milestone with a `Same` prediction on a lens over the loaded data
shows both machines really did start from the same place.
