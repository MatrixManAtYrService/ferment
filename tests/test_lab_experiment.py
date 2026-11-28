import dataclasses
import datetime as dt
import json
from decimal import Decimal
from typing import ClassVar

import pytest

from ferment.lab import DiffTemplate, Experiment, experiment, fermenter


@dataclasses.dataclass(frozen=True)
class FeeCtd:  # as eda's generated rows name their table
    __table__: ClassVar[str] = "fee_ctd"
    __database__: ClassVar[str] = "billing_bookkeeper"
    id: int
    billing_entity_uuid: str
    fee_code: str
    amount: Decimal
    modified_timestamp: dt.datetime


FEES = DiffTemplate.table(
    "fee_ctd", FeeCtd, where="fee_code <> 'X'",
    keys=lambda r: (r.billing_entity_uuid, r.fee_code), ignore=lambda r: (r.id, r.modified_timestamp),
)  # fmt: skip
T = dt.datetime(2026, 10, 24, tzinfo=dt.UTC)


def fee(id_: int, be: str, code: str, amount: str) -> FeeCtd:
    return FeeCtd(id_, be, code, Decimal(amount), T + dt.timedelta(minutes=id_))


def test_templates_read_field_names_from_their_lambdas_and_tables_from_the_row_type():
    assert FEES.keys == ["billing_entity_uuid", "fee_code"] and FEES.ignore == ["id", "modified_timestamp"]
    assert (FEES.database, FEES.sql) == ("billing_bookkeeper", "SELECT * FROM fee_ctd WHERE fee_code <> 'X'")
    with pytest.raises(TypeError, match="give the row type both"):
        DiffTemplate.table("x", dict, keys=lambda r: (r.a,))


def test_diff_matches_on_keys_skips_ignored_fields_and_groups_by_the_first_key():
    prod = [fee(1, "BE1", "A", "1.00"), fee(2, "BE1", "B", "2.00"), fee(3, "BE2", "A", "5.00")]
    ferm = [fee(11, "BE1", "A", "1.00"), fee(12, "BE1", "B", "2.01"), fee(13, "BE3", "A", "0")]
    x = Experiment("t")
    differing = x.diff([FEES], prod={"fee_ctd": prod}, fermenter={"fee_ctd": ferm})
    assert differing.groups() == ["BE1", "BE2", "BE3"]  # BE1's A matched: ids and timestamps ignored
    report = x.report(differing=differing.labelled(merchant={"BE1": "M1"}))
    assert report["differing"] == [
        {"group": "BE1", "merchant": "M1", "diffs": {"fee_ctd": [
            {"billing_entity_uuid": "BE1", "fee_code": "B", "amount": {"prod": "2.00", "fermenter": "2.01"}}]}},
        {"group": "BE2", "merchant": None, "diffs": {"fee_ctd": [
            {"billing_entity_uuid": "BE2", "fee_code": "A", "only_in": "prod",
             "amount": {"prod": "5.00", "fermenter": None}}]}},
        {"group": "BE3", "merchant": None, "diffs": {"fee_ctd": [
            {"billing_entity_uuid": "BE3", "fee_code": "A", "only_in": "fermenter",
             "amount": {"prod": None, "fermenter": "0"}}]}},
    ]  # fmt: skip
    json.dumps(report)  # all JSON


def test_rows_matching_twice_on_one_side_are_an_error_not_a_silent_pick():
    x = Experiment("t")
    with pytest.raises(ValueError, match="two prod rows"):
        x.diff([FEES], prod={"fee_ctd": [fee(1, "B", "A", "1"), fee(2, "B", "A", "1")]}, fermenter={"fee_ctd": []})


def test_an_experiment_keeps_notes_and_counts_its_stack_toward_stages(monkeypatch):
    from ferment.lab.stack import Build, Stack, pinned

    monkeypatch.setattr(fermenter, "inputs", {})
    stack = Stack(name="s", services={"job-execution": pinned("job-execution", "8" * 40, build=Build(command="make"))})

    @experiment(stack=stack)
    def replay(x: Experiment):
        x.note(attempt=1, misses=3)
        return x.report(cycle=dt.date(2026, 10, 24), attempts=1)

    report = replay.run()
    assert report["experiment"] == "replay" and report["cycle"] == "2026-10-24"
    assert [n["misses"] for n in report["notes"]] == [3]
    assert report["inputs"]["stack"] == f"s#{stack.fingerprint[:16]}" and fermenter.inputs == report["inputs"]


def test_an_experiments_variants_each_count_their_own_stack_while_their_turn_runs(monkeypatch):
    from ferment.lab.stack import Build, Stack, pinned

    monkeypatch.setattr(fermenter, "inputs", {})
    make = Build(command="make")
    before = Stack(name="before", services={"ledger": pinned("ledger", "1" * 40, build=make)})
    after = Stack(name="after", services={"ledger": pinned("ledger", "2" * 40, build=make)})
    seen = []

    @experiment(variants={"before": before, "after": after})
    def compare(x: Experiment):
        for name, stack in x.variants():
            seen.append((name, stack.name, fermenter.inputs["stack"]))
        assert "stack" not in fermenter.inputs  # between turns, and after: no variant's pins
        return x.report(n=len(seen))

    report = compare.run()
    assert seen == [("before", "before", f"before#{before.fingerprint[:16]}"),
                    ("after", "after", f"after#{after.fingerprint[:16]}")]  # fmt: skip
    assert report["variants"] == {"before": {"ledger": "1" * 40}, "after": {"ledger": "2" * 40}}
    assert [n["variant"] for n in report["notes"]] == ["before", "after"]
    with pytest.raises(TypeError, match="not both"):
        experiment(stack=before, variants={"after": after})
