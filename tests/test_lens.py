import dataclasses
from collections.abc import Iterable
from decimal import Decimal

import pytest

from ferment.lab.lens import Changed, DuplicateKey, Entry, Lens, OnlyIn, Reading, as_json, diff, observe


@dataclasses.dataclass(frozen=True, order=True)
class Key:
    entity: str
    fee_code: str


@dataclasses.dataclass(frozen=True)
class Totals:
    n: int
    amount: Decimal


@dataclasses.dataclass(frozen=True)
class Fees(Lens[Key, Totals]):
    name = "fees"
    rows: tuple[tuple[str, str, int, str], ...]

    def read(self) -> Iterable[Entry[Key, Totals]]:
        return [Entry(Key(e, f), Totals(n, Decimal(a))) for e, f, n, a in self.rows]


A = (("be1", "X", 1, "1.50"), ("be2", "X", 2, "3.00"), ("be3", "Y", 1, "9.99"))


def test_the_order_a_lens_yields_in_does_not_change_the_hash():
    assert observe(Fees(A)).sha256 == observe(Fees(A[::-1])).sha256
    assert observe(Fees(A)).count == 3


def test_a_changed_value_changes_the_hash():
    other = (*A[:2], ("be3", "Y", 1, "9.98"))
    assert observe(Fees(A)).sha256 != observe(Fees(other)).sha256


def test_two_entries_with_one_key_are_refused():
    with pytest.raises(DuplicateKey, match="be1"):
        observe(Fees((A[0], A[0])))


def test_a_reading_survives_its_blob_exactly():
    reading = observe(Fees(A))
    again = Reading.of("fees", reading.content)
    assert again == reading
    assert list(again.entries(Fees))[0] == Entry(Key("be1", "X"), Totals(1, Decimal("1.50")))


def test_diff_reports_each_side_and_what_changed_in_key_order():
    old = observe(Fees(A))
    new = observe(Fees((A[0], ("be2", "X", 2, "3.25"), ("be4", "Z", 5, "0.00"))))
    found = list(diff(Fees, old.entries(Fees), new.entries(Fees)))
    assert found == [
        Changed(Key("be2", "X"), Totals(2, Decimal("3.00")), Totals(2, Decimal("3.25"))),
        OnlyIn("a", Key("be3", "Y"), Totals(1, Decimal("9.99"))),
        OnlyIn("b", Key("be4", "Z"), Totals(5, Decimal("0.00"))),
    ]
    assert as_json(found[0], ("old", "new")) == {
        "key": {"entity": "be2", "fee_code": "X"},
        "changed": {"amount": {"old": "3.00", "new": "3.25"}},
    }
    assert as_json(found[1], ("old", "new"))["only_in"] == "old"


def test_equal_readings_have_no_diff():
    r = observe(Fees(A))
    assert list(diff(Fees, r.entries(Fees), r.entries(Fees))) == []


def test_a_lens_names_its_types():
    assert Fees.types() == (Key, Totals)
