"""State, before the run, how the arms' results will relate, and judge it after.

    def predict(self) -> list[Prediction]:                         # in an ExperimentStructure subclass
        return [
            Same(lenses.billing.Actions),                           # "no customer's bill changes"
            Same(lenses.billing.FeeCtd, on_refuted=Stop),
            Differs(lenses.billing.Actions, between=(self.old, self.new)),  # "bills change: show me how"
            Predicate(lenses.airflow.PoolPeak, on=self.v3, claim="at most 1 at once",
                      check=lambda entries: all(e.value.peak <= 1 for e in entries)),
            Trend(lenses.jobs.JobsAtOnce, among=self.windows, x=lambda arm: arm.heartbeat_s,
                  y=lambda entries: max(e.value.peak for e in entries),
                  claim="the peak rises linearly with the window", check=linear(min_r2=0.9)),
        ]

A prediction is falsifiable: the run either confirms it or refutes it, and a
run that couldn't decide says so (`undecided`) instead of passing. Each
prediction points at the arms it is about (`self.v3`, not "v3"), so the type
checker catches an arm the experiment doesn't have.

- `Same(lens, between=)`: two arms see the same thing through `lens` at every
  milestone both observed. When refuted, the judgement names the first
  milestone where they diverged and lists the differences in the final results.
- `Differs(lens, between=)`: two arms' final results differ through `lens`.
  The judgement always lists the differences, for a person to check that they
  are the ones expected. An empty diff refutes it.
- `Predicate(lens, on=, check=, claim=, at=)`: one arm's final result
  through `lens` (or its reading at milestone `at`) satisfies `check`.
- `Unchanged(lens, on=, between=)`: one arm sees the same thing through `lens`
  at two of its own milestones: a job's rerun after a backout, say, against
  its first run. When refuted, the judgement lists the differences.
- `Trend(lens, x=, y=, check=, claim=, among=)`: reduce each arm to a point,
  `x` from what the arm was given and `y` from its final result through
  `lens`, and check the points' shape (`linear`, `monotonic`, or your own).

`Same` and `Differs` compare a pair. In an experiment of two arms, `between`
defaults to them; with more, give the pair. `Trend` takes every arm unless
`among` gives some: a sweep (`self.windows`), or a sequence of arms.

`on_refuted=Stop` on a `Same` stops both arms at the first milestone where
they are seen to diverge, and snapshots each there, so a difference nobody
expected costs no more of the run than it takes to show up.
"""

from __future__ import annotations

import abc
import dataclasses
import enum
import itertools
from collections.abc import Callable, Mapping, Sequence
from typing import Any, Literal

from pydantic import BaseModel

from ferment.flow.milestones import Seen, Trail, first_divergence
from ferment.lab.lens import Entry, Lens, Ordered, Reading, as_json, diff

Verdict = Literal["confirmed", "refuted", "undecided"]
Load = Callable[[Seen], Reading]  # Get a reading's entries from the store, fetching them if need be.
Point = tuple[float, float]  # One arm's (x, y) in a Trend.
NamedArms = Mapping[str, Any]  # The experiment's arms, by name (ExperimentStructure.arms).
SHOWN = 2000  # List at most this many differences in a report; `differences` still counts them all.


class OnRefuted(enum.Enum):
    CARRY_ON = "carry on"  # Finish both arms; the trails say afterwards where they diverged.
    STOP = "stop"  # Stop both arms at the first milestone they are seen to diverge, and snapshot each there.


CarryOn, Stop = OnRefuted.CARRY_ON, OnRefuted.STOP


class Undecidable(ValueError):
    """Raised by a Trend's `check` when the points can't decide it: too few of them, say."""


class Judgement(BaseModel):
    """Record how one prediction came out."""

    prediction: str
    lens: str
    arms: list[str] = []  # The arms the prediction is about.
    verdict: Verdict
    why: str
    first_divergence: str | None = None  # The first milestone at which the arms were seen to differ.
    compared_at: str | None = None  # The milestone whose readings `deltas` compare.
    differences: int = 0
    deltas: list[dict[str, Any]] = []  # The first SHOWN differences (ferment.lab.lens.as_json).
    points: list[dict[str, Any]] = []  # A Trend's points: {"arm", "x", "y"}, by x.


def name_of(arms: NamedArms, arm: object) -> str:
    """Name `arm` among the experiment's arms, or fail: it was built outside the experiment's structure."""
    found = next((n for n, a in arms.items() if a is arm), None) or next((n for n, a in arms.items() if a == arm), None)
    if found is None:
        raise ValueError(f"a prediction is about an arm that isn't one of the experiment's: {', '.join(arms)}")
    return found


@dataclasses.dataclass(frozen=True)
class Prediction(abc.ABC):
    """Predict something about the arms' results through one lens."""

    lens: type[Lens[Any, Any]]

    @abc.abstractmethod
    def describe(self, arms: NamedArms) -> str:
        """Say what is predicted, naming the arms."""

    @abc.abstractmethod
    def about(self, arms: NamedArms) -> tuple[str, ...]:
        """Name the arms this prediction is about. Raise ValueError if it can't."""

    @abc.abstractmethod
    def judge(self, arms: NamedArms, trails: Mapping[str, Trail], load: Load) -> Judgement:
        """Judge the prediction from the arms (by name) and their trails."""

    def _judgement(self, arms: NamedArms, about: Sequence[str], verdict: Verdict, why: str, **more: Any) -> Judgement:
        return Judgement(prediction=self.describe(arms), lens=self.lens.name, arms=list(about), verdict=verdict,
                         why=why, **more)  # fmt: skip


@dataclasses.dataclass(frozen=True)
class Pairwise(Prediction):
    """Compare two arms through `lens`: `between`, or the experiment's only two."""

    between: tuple[object, object] | None = None

    def about(self, arms: NamedArms) -> tuple[str, str]:
        if self.between is not None:
            return name_of(arms, self.between[0]), name_of(arms, self.between[1])
        names = list(arms)
        if len(names) != 2:
            raise ValueError(f"{type(self).__name__}({self.lens.name}) compares two arms: give them with "
                             f"between=(...), from {', '.join(names)}")  # fmt: skip
        return names[0], names[1]

    def _pair_text(self, arms: NamedArms, word: str) -> str:
        return f" {word} {' and '.join(self.about(arms))}" if self.between or len(arms) != 2 else ""

    def _compare(self, pair: tuple[str, str], trails: Mapping[str, Trail], load: Load
                 ) -> tuple[str, int, list[dict[str, Any]]] | None:  # fmt: skip
        """Diff two arms' readings at the last milestone both observed the lens. None if there is no such one."""
        a_trail, b_trail = trails[pair[0]], trails[pair[1]]
        both = [m for m in a_trail.points(self.lens.name) if b_trail.at(m, self.lens.name) is not None]
        if not both:
            return None
        a, b = a_trail.at(both[-1], self.lens.name), b_trail.at(both[-1], self.lens.name)
        assert a is not None and b is not None
        if a.ref == b.ref:
            return both[-1], 0, []
        deltas = diff(self.lens, load(a).entries(self.lens), load(b).entries(self.lens))
        shown = [as_json(d, pair) for d in itertools.islice(deltas, SHOWN)]
        return both[-1], len(shown) + sum(1 for _ in deltas), shown


@dataclasses.dataclass(frozen=True)
class Same(Pairwise):
    """Predict that two arms see the same thing through `lens` at every milestone both observed."""

    on_refuted: OnRefuted = CarryOn

    def describe(self, arms: NamedArms) -> str:
        return f"{self.lens.name}: the same{self._pair_text(arms, 'in') or ' in both arms'}"

    def judge(self, arms: NamedArms, trails: Mapping[str, Trail], load: Load) -> Judgement:
        pair = self.about(arms)
        compared = self._compare(pair, trails, load)
        if compared is None:
            return self._judgement(arms, pair, "undecided", "the arms observed this lens at no common milestone")
        first = first_divergence(self.lens.name, trails[pair[0]], trails[pair[1]])
        at, n, deltas = compared
        if first is None:
            return self._judgement(arms, pair, "confirmed", f"identical at every common milestone, through {at}",
                                   compared_at=at)  # fmt: skip
        return self._judgement(arms, pair, "refuted", f"the arms first differ at {first}", first_divergence=first,
                               compared_at=at, differences=n, deltas=deltas)  # fmt: skip


@dataclasses.dataclass(frozen=True)
class Differs(Pairwise):
    """Predict that two arms' final results differ through `lens`, and list how, for a person to check."""

    def describe(self, arms: NamedArms) -> str:
        return f"{self.lens.name}: differs{self._pair_text(arms, 'between') or ' between the arms'}"

    def judge(self, arms: NamedArms, trails: Mapping[str, Trail], load: Load) -> Judgement:
        pair = self.about(arms)
        compared = self._compare(pair, trails, load)
        if compared is None:
            return self._judgement(arms, pair, "undecided", "the arms observed this lens at no common milestone")
        at, n, deltas = compared
        if n == 0:
            return self._judgement(arms, pair, "refuted", f"identical at {at}: the change made no difference here",
                                   compared_at=at)  # fmt: skip
        first = first_divergence(self.lens.name, trails[pair[0]], trails[pair[1]])
        return self._judgement(arms, pair, "confirmed",
                               f"{n:,} differences at {at}: check they are the ones expected",
                               first_divergence=first, compared_at=at, differences=n, deltas=deltas)  # fmt: skip


@dataclasses.dataclass(frozen=True)
class Predicate[K: Ordered, V](Prediction):
    """Predict that one arm's final result through `lens` satisfies `check`. `claim` says what that means."""

    lens: type[Lens[K, V]]
    on: object  # The arm: `self.v3`.
    claim: str
    check: Callable[[Sequence[Entry[K, V]]], bool]
    at: str | None = None  # A milestone: judge the arm's reading there, not its last.

    def describe(self, arms: NamedArms) -> str:
        where = f" at {self.at}" if self.at else ""
        return f"{self.lens.name} ({name_of(arms, self.on)}){where}: {self.claim}"

    def about(self, arms: NamedArms) -> tuple[str, ...]:
        return (name_of(arms, self.on),)

    def judge(self, arms: NamedArms, trails: Mapping[str, Trail], load: Load) -> Judgement:
        [name] = self.about(arms)
        seen = trails[name].at(self.at, self.lens.name) if self.at else trails[name].last(self.lens.name)
        if seen is None:
            where = f" at {self.at}" if self.at else ""
            return self._judgement(arms, [name], "undecided", f"the {name} arm never observed this lens{where}")
        entries = list(load(seen).entries(self.lens))
        held = self.check(entries)
        shown = [{"key": as_json_fields(e.key), "value": as_json_fields(e.value)} for e in entries[:SHOWN]]
        return self._judgement(arms, [name], "confirmed" if held else "refuted",
                               f"at {seen.point}, {len(entries):,} entries", compared_at=seen.point,
                               deltas=shown)  # fmt: skip


@dataclasses.dataclass(frozen=True)
class Unchanged[K: Ordered, V](Prediction):
    """Predict that one arm sees the same thing through `lens` at two of its milestones, `between`."""

    lens: type[Lens[K, V]]
    on: object  # The arm: `self.v3`.
    between: tuple[str, str]  # Two milestones the arm observes `lens` at, earlier first.

    def describe(self, arms: NamedArms) -> str:
        return f"{self.lens.name} ({name_of(arms, self.on)}): the same at {self.between[0]} and {self.between[1]}"

    def about(self, arms: NamedArms) -> tuple[str, ...]:
        return (name_of(arms, self.on),)

    def judge(self, arms: NamedArms, trails: Mapping[str, Trail], load: Load) -> Judgement:
        [name] = self.about(arms)
        a, b = (trails[name].at(point, self.lens.name) for point in self.between)
        if a is None or b is None:
            both = " and ".join(self.between)
            return self._judgement(arms, [name], "undecided", f"the {name} arm didn't observe this lens at {both}")
        at = self.between[1]
        if a.ref == b.ref:
            return self._judgement(arms, [name], "confirmed", f"identical at {' and '.join(self.between)}",
                                   compared_at=at)  # fmt: skip
        deltas = diff(self.lens, load(a).entries(self.lens), load(b).entries(self.lens))
        shown = [as_json(d, self.between) for d in itertools.islice(deltas, SHOWN)]
        n = len(shown) + sum(1 for _ in deltas)
        return self._judgement(arms, [name], "refuted", f"{n:,} differences from {self.between[0]} to {at}",
                               compared_at=at, differences=n, deltas=shown)  # fmt: skip


@dataclasses.dataclass(frozen=True)
class Trend[K: Ordered, V](Prediction):
    """Predict the shape of the arms' results: each arm is a point, `x` from its flow, `y` from its final result.

    `check` gets the points sorted by x, and may raise Undecidable when they can't decide it. `among` limits
    the arms to a sweep (`self.windows`) or a sequence of arms; by default it takes every one.
    """

    lens: type[Lens[K, V]]
    x: Callable[[Any], float]  # The arm (its flow) -> the value the experimenter chose for it.
    y: Callable[[Sequence[Entry[K, V]]], float]  # The arm's final entries through `lens` -> what it measured.
    claim: str
    check: Callable[[Sequence[Point]], bool]
    among: Mapping[str, object] | Sequence[object] | None = None

    def describe(self, arms: NamedArms) -> str:
        return f"{self.lens.name} across {', '.join(self.about(arms))}: {self.claim}"

    def about(self, arms: NamedArms) -> tuple[str, ...]:
        if self.among is None:
            return tuple(arms)
        chosen = self.among.values() if isinstance(self.among, Mapping) else self.among
        return tuple(name_of(arms, a) for a in chosen)

    def judge(self, arms: NamedArms, trails: Mapping[str, Trail], load: Load) -> Judgement:
        names = self.about(arms)
        found: list[tuple[float, float, str]] = []
        for name in names:
            seen = trails[name].last(self.lens.name)
            if seen is None:
                return self._judgement(arms, names, "undecided", f"the {name} arm never observed this lens")
            found.append((self.x(arms[name]), self.y(list(load(seen).entries(self.lens))), name))
        found.sort()
        rows = [{"arm": name, "x": x, "y": y} for x, y, name in found]
        try:
            held = self.check([(x, y) for x, y, _ in found])
        except Undecidable as e:
            return self._judgement(arms, names, "undecided", str(e), points=rows)
        shown = ", ".join(f"({x:g}, {y:g})" for x, y, _ in found)
        return self._judgement(arms, names, "confirmed" if held else "refuted", f"points {shown}", points=rows)


def linear(min_r2: float = 0.9) -> Callable[[Sequence[Point]], bool]:
    """Make the check: do the points lie close to a line? (Is a least-squares fit's R² at least `min_r2`?)

    Two points always lie on a line, so it takes three or more x values.
    """

    def check(points: Sequence[Point]) -> bool:
        if len({x for x, _ in points}) < 3:
            raise Undecidable("a line needs points at three or more x values")
        n = len(points)
        mx, my = sum(x for x, _ in points) / n, sum(y for _, y in points) / n
        sxx = sum((x - mx) ** 2 for x, _ in points)
        sxy = sum((x - mx) * (y - my) for x, y in points)
        syy = sum((y - my) ** 2 for _, y in points)
        if syy == 0:
            return True  # Flat: on the line y = my exactly.
        return sxy * sxy / (sxx * syy) >= min_r2

    return check


def monotonic(increasing: bool = True, strict: bool = False) -> Callable[[Sequence[Point]], bool]:
    """Make the check: does y only rise as x does (or only fall, with increasing=False)?"""

    def check(points: Sequence[Point]) -> bool:
        if len(points) < 2:
            raise Undecidable("a direction needs two or more points")
        steps = [b - a if increasing else a - b for (_, a), (_, b) in itertools.pairwise(points)]
        return all(s > 0 for s in steps) if strict else all(s >= 0 for s in steps)

    return check


def as_json_fields(v: Any) -> Any:
    from ferment.lab.lens import _fields

    return _fields(v)


def overall(judgements: Sequence[Judgement]) -> Verdict:
    """Combine the judgements: refuted if any is, else undecided if any is, else confirmed."""
    verdicts = {j.verdict for j in judgements}
    if "refuted" in verdicts:
        return "refuted"
    return "undecided" if "undecided" in verdicts or not verdicts else "confirmed"
