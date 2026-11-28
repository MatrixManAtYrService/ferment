# Predictions

An experiment says before the run how the arms' results will relate.
`predict(self)` returns a list of predictions, and after the run each one is
judged *confirmed*, *refuted* or *undecided*. The run's verdict is refuted
if any judgement is, else undecided if any is, else confirmed.

Every prediction names a lens **class**. The arms observe lens
**instances** at their milestones ([lenses.md](lenses.md)), and the
prediction is about what instances of that class saw.

| Prediction | Claims | Judged from |
|---|---|---|
| `Same(lens, between=(a, b))` | Two arms see the same thing, at every milestone both observed | trail hashes, then the readings for the deltas |
| `Differs(lens, between=(a, b))` | They see something different, at some milestone | the same |
| `Predicate(lens, on=arm, claim=, check=, at=None)` | One arm's reading satisfies `check` | the reading at milestone `at`, or the last one |
| `Unchanged(lens, on=arm, between=(m1, m2))` | One arm sees the same thing at two of its milestones | that arm's trail |
| `Trend(lens, x=, y=, claim=, check=, among=)` | A shape across arms: each arm is a point | each arm's last reading |

`between` may be left out when the experiment has exactly two arms.

## Same and Differs

`Same` compares the hashes at each milestone both arms observed through the
lens. When they differ, the judgement names the **first divergence** (the
earliest such milestone) and lists the deltas there: keys only in one arm,
and for keys in both, the fields that changed, old and new.

`on_refuted=Stop` stops both arms at the first milestone where they're seen
to diverge, and snapshots each one there, so you can restore both and look.
This works even when the arms are on different fermenters: each watches the
other's trail as it's published. Fermenters that share neither a shelf nor an
attached machine see each other's trails only at the final compare, so there
the stop comes late. With the default `CarryOn`, both arms
finish, and the trails say afterwards where they parted.

Sameness is exact over what the lens keeps. Tolerance goes in the lens, not
in the prediction ([lenses.md](lenses.md#what-the-same-means)).

## A negative arm

A comparison that can't fail tells you nothing. A correct port and a lens
that drops the field that differs look the same. So give the experiment an
arm with a deliberate fault, and predict that it differs:

```python
broken: flow.Equivalence   # The rewrite with its last candidate dropped from every answer.
...
Differs(lenses.service.Answers, between=(self.reference, self.broken)),
```

If the lens or its canonicalization swallows the fault, the experiment is
refuted. That's the failure you want to see before trusting a `Same`. Aim
one negative arm at each allowance the lens makes (a score just past the
rounding, two tied items swapped, a canonical form that differs only in
spelling) so that each allowance is shown not to hide a real difference.

## Predicate: properties, not sameness

Some outputs aren't comparable between implementations. A search bounded by
wall-clock time explores as far as the machine lets it, so its routes depend
on speed. For those, predict a property of each arm on its own:

```python
Predicate(lenses.service.RouteProperties, on=self.candidate,
          claim="every route is valid and ends in buyable leaves", check=self.routes_sound),
Predicate(lenses.service.RouteProperties, on=self.reference,
          claim="every route is valid and ends in buyable leaves", check=self.routes_sound),
```

`at="answered"` judges the reading at that milestone instead of the last one.

## Unchanged: what must not move

`Unchanged` holds one arm to the same reading at two of its milestones. Use
it for "this step must not change what that lens sees":

```python
# The cache is only an optimization: answering the corpus twice gives the same answers.
# (`answered_again`: a milestone the flow reaches after sending the corpus a second time.)
Unchanged(lenses.service.Answers, on=self.candidate, between=("answered", "answered_again")),
```

## Trend: a shape across a sweep

```python
Trend(lenses.service.Timings, among=self.workers, x=lambda arm: arm.workers,
      y=lambda entries: sum(e.value.ms for e in entries) / len(entries),
      claim="per-request time doesn't grow with workers", check=monotonic(increasing=False)),
```

`check` gets the points sorted by `x`. `linear(min_r2=)` and
`monotonic(increasing=, strict=)` are provided. A check can raise
`Undecidable` when the points can't decide it: two points never decide a
line, for instance.

## Reading a judgement

```json
{"prediction": "answers: the same in reference and candidate", "verdict": "refuted",
 "first_divergence": "answered", "differences": 3,
 "deltas": [{"key": {"endpoint": "/api/expand", "case": "c-0412"},
             "changed": {"top": {"old": ["a", "b", "c"], "new": ["a", "c", "b"]}}}]}
```

The report also lists `varied` (every flow field that differs between arms,
with each arm's value) and `given`. Check `varied` first: if it lists
something you didn't mean to vary, the verdict is about that too.
