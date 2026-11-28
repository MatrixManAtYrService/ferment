from ferment.lab.fermenter import parse_table


def test_a_wide_last_column_parses_whole():
    wide = "x" * 3000  # the client pads to about 1 KB: the header and short rows end before the border
    border = "+----+" + "-" * (len(wide) + 2) + "+"
    out = "\n".join([border, "| id | b" + " " * 1020 + " |", border, f"| 1  | {wide} |", "| 2  | short |", border])
    assert parse_table(out) == [{"id": "1", "b": wide}, {"id": "2", "b": "short"}]
