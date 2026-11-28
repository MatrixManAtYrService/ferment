import json
import re

import pytest

from ferment.lab.page import Chart, Charts, Fact, Facts, Page, Series, Table, Text, markdown, render


def charts_of(html: str) -> list[dict]:
    return json.loads(re.search(r'<script type="application/json" id="charts">(.*?)</script>', html, re.S).group(1))


def test_a_page_is_one_file_with_its_charts_data_and_both_themes():
    html = render(Page("Paging", subtitle="before vs after", blocks=[
        Text("A **fix** for `OFFSET`.", heading="Why"),
        Facts([Fact("1", "pass")]),
        Charts("Time", [Chart("app sub", [Series("before", [2000, 20000], [20.0, 27.1], slot=1),
                                         Series("after", [2000, 20000], [10.0, 19.7], slot=2)],
                              x_title="actions", y_title="seconds", log_x=True)]),
        Table(["job", "left"], [["app sub", 99997]], numeric=[1]),
    ]), footer="Experiment 14")  # fmt: skip
    assert "<strong>fix</strong>" in html and "<code>OFFSET</code>" in html
    assert '<td class="num">99,997</td>' in html and "Experiment 14" in html
    assert "--series-2: #eb6834;" in html and "--series-2: #d95926;" in html  # light and dark: each its own step
    assert 'data-theme="dark"' in html and "prefers-color-scheme: dark" in html
    (chart,) = charts_of(html)
    assert chart["log_x"] and [s["slot"] for s in chart["series"]] == [1, 2]


def test_nothing_in_the_data_can_end_the_script_early_or_inject_markup():
    html = render(Page("<b>t</b>", blocks=[Charts("x", [Chart("c", [Series("</script><script>alert(1)", [1], [1])])])]))
    assert "<script>alert(1)" not in html and "&lt;b&gt;t&lt;/b&gt;" in html
    assert charts_of(html)[0]["series"][0]["name"] == "</script><script>alert(1)"


def test_charts_refuse_what_the_method_rules_out():
    with pytest.raises(ValueError, match="slot 9"):
        Series("ninth", [1], [1], slot=9)  # a ninth series folds into Other or a facet
    with pytest.raises(ValueError, match="2 x values, 1 y"):
        Series("s", [1, 2], [1])
    with pytest.raises(ValueError, match="line or bar"):
        Chart("pie", [], kind="pie")


def test_equal_axes_put_both_on_one_scale_for_a_part_against_its_whole():
    chart = Chart("left", [Series("before", [2000, 200000], [995, 99997])], equal_axes=True)
    html = render(Page("p", blocks=[Charts("Left behind", [chart])]))
    (spec,) = charts_of(html)
    assert spec["equal_axes"] and 'class="chart square"' in html
    with pytest.raises(ValueError, match="equal_axes"):
        Chart("c", [], equal_axes=True, log_x=True)  # a log scale can't be the same scale as a linear one
    with pytest.raises(ValueError, match="equal_axes"):
        Chart("c", [], equal_axes=True, kind="bar")


def test_shades_give_a_second_level_of_identity_with_a_marker_beside_them():
    chart = Chart("t", [Series("a, before", [1, 2], [1, 2], shade="blue-dark", symbol="circle"),
                        Series("b, before", [1, 2], [2, 3], shade="blue-light", symbol="square"),
                        Series("a, after", [1, 2], [1, 1], shade="red-dark", symbol="circle")],
                  end_labels=False)  # fmt: skip
    html = render(Page("p", blocks=[Charts("x", [chart])]))
    (spec,) = charts_of(html)
    marks = [(s["shade"], s["symbol"]) for s in spec["series"]]
    assert marks[:2] == [("blue-dark", "circle"), ("blue-light", "square")]
    assert "--shade-red-light: #ef8f8e;" in html and "--shade-red-light: #df6867;" in html  # light and dark steps
    assert 'class="chart tall"' in html and not spec["end_labels"]
    with pytest.raises(ValueError, match="shade 'green'"):
        Series("s", [1], [1], shade="green")


def test_a_page_from_markdown_puts_the_reports_numbers_and_charts_where_it_says():
    chart = Chart("app sub", [Series("before", [1, 2], [3, 4], slot=1)])
    page = markdown(
        "# Paging\n> {before} and {after}\n\n## Summary\n\n{rows:,} rows, *once*, see [the doc](https://x.test/d).\n\n"
        "- `LIMIT {n}` and {braces} like `(a, b)`\n- a second item\n  that wraps\n\n"
        "## Time\n\nAbove the chart.\n\n{{time}}\n\n{{table}}\n",
        {"before": "5d77fd8", "after": "3106eb4", "rows": 800000, "n": 500, "braces": "{x}"},
        {"time": [chart], "table": Table(["a"], [[1]])},
    )
    assert page.title == "Paging" and page.subtitle == "5d77fd8 and 3106eb4"
    text, charts, table = page.blocks
    assert text == Text("800,000 rows, *once*, see [the doc](https://x.test/d).\n\n"
                        "- `LIMIT 500` and {x} like `(a, b)`\n- a second item\n  that wraps",
                        heading="Summary")  # fmt: skip
    assert charts == Charts("Time", [chart], text="Above the chart.") and isinstance(table, Table)
    html = render(page)
    assert "<em>once</em>" in html and '<a href="https://x.test/d">the doc</a>' in html
    assert "<li><code>LIMIT 500</code> and {x} like <code>(a, b)</code></li>\n" in html
    assert "<li>a second item\nthat wraps</li>" in html


def test_markdown_shows_indented_lines_as_code_and_numbered_lines_as_a_list():
    page = markdown("# P\n\n## Paging\n    [A  B]  C   # <first>\n\n     C  [D]\n\nThen:\n\n1. one\n2. two\n   wraps\n")
    html = render(page)
    assert "<pre><code>[A  B]  C   # &lt;first&gt;\n\n C  [D]\n</code></pre>\n<p>Then:</p>" in html
    assert "<ol>\n<li>one</li>\n<li>two\nwraps</li>\n</ol>" in html


def test_markdown_that_asks_for_what_the_page_doesnt_give_is_an_error():
    with pytest.raises(KeyError, match="rowz"):
        markdown("# P\n\n{rowz} rows", {"rows": 1})
    with pytest.raises(KeyError, match="chart"):
        markdown("# P\n\n{{chart}}", {}, {})
    with pytest.raises(KeyError, match="table"):
        markdown("# P\n\nno table here", {}, {"table": Table(["a"], [])})


def test_an_explorer_carries_its_differences_and_its_script():
    from ferment.lab.page import Explorer, Page, render

    items = [{"group": "BE1", "merchant": "M1", "diffs": {"actions": [
        {"billing_entity_uuid": "BE1", "kind": "plan", "only_in": "prod", "n": {"prod": 2, "fermenter": None}}]}},
        {"group": "BE2", "merchant": "M</script>", "diffs": {}}]  # fmt: skip
    out = render(Page("Replay", [Explorer(items, heading="Differences")]))
    data = out.split('class="explorer-data">')[1].split("</script>")[0]
    assert json.loads(data) == {"items": items, "sides": ["prod", "replay"]}  # no tag inside: the script stays shut
    assert "const {items, sides}" in out and 'class="ex-panes"' in out
    assert "const {items, sides}" not in render(Page("Plain", []))  # only pages with one carry the script


def test_markers_sides_data_and_csv_reach_the_page():
    import json
    import re

    from ferment.lab.page import Chart, Charts, Data, Marker, Page, Series, Table, render

    out = render(Page("t", [
        Charts("h", [Chart("c", [Series("prod", ["2026-10-01", "2026-11-01"], [1, 2])], x_dates=True,
                           detail="SELECT * FROM job_runs WHERE cycle = $cycle",
                           markers=[Marker("2026-11-01", "1 note", "why?", flagged=True)])], side=True),
        Table(["a"], [[1]], csv="x.csv"),
        Data({"job_runs": ["../data/x/job_runs.parquet"]}),
    ]))  # fmt: skip
    spec = json.loads(re.search(r'id="charts">(.*?)</script>', out, re.S).group(1))[0]
    assert spec["x_dates"] and "$cycle" in spec["detail"]
    assert spec["markers"] == [{"x": "2026-11-01", "label": "1 note", "text": "why?", "flagged": True}]
    assert 'data-side="0"' in out and 'class="with-side"' in out
    assert json.loads(re.search(r'id="page-data">(.*?)</script>', out, re.S).group(1)) == {
        "job_runs": ["../data/x/job_runs.parquet"]}  # fmt: skip
    assert 'data-file="x.csv"' in out and "duckdb-wasm@1.29.0" in out
    script = re.findall(r"<script>(.*?)</script>", out, re.S)[0]
    assert "\n]/.test" not in script and ".join('\n')" not in script  # escapes survive into the JS


def test_detail_needs_a_date_axis():
    import pytest

    from ferment.lab.page import Chart, Series

    with pytest.raises(ValueError, match="detail"):
        Chart("c", [Series("a", [1], [1])], detail="SELECT 1")
