"""An experiment's results as a web page: one self-contained HTML file to
publish (GitHub Pages serves a repo's docs/ folder) and link to.

    def page(report: dict) -> Page:
        return Page(title="...", blocks=[
            Text("What this shows ..."),
            Facts([Fact("199,997", "actions backed out in one pass")]),
            Charts("Time to back it all out", [
                Chart("App sub actions", x_title="actions", y_title="seconds", log_x=True,
                      series=[Series("before", xs, ys, slot=1), Series("after", xs, ys2, slot=2)]),
            ]),
            Table(["job", "actions", ...], rows),
        ])

    @experiment(variants=..., page=page)

The runner renders it from the report when the run succeeds (page.html
beside report.json); a consumer CLI saves it locally, under
docs/experiments/<script>/<id>.html.

How it looks follows the dataviz method, not taste: series take fixed
categorical slots by what they are (a variant keeps its color in every chart),
one y axis per chart (two measures: two charts), thin lines and 8px markers,
a legend plus direct labels at the line ends, hover on every mark, a table of
every number, and light and dark each with their own validated steps (CSS
variables the page resolves when it draws and redraws on a theme change).
Plotly comes from its CDN; everything else is in the file.
"""

from __future__ import annotations

import dataclasses
import html
import json
import re
from collections.abc import Sequence
from typing import Any

from markdown_it import MarkdownIt

PLOTLY = "https://cdn.plot.ly/plotly-2.35.2.min.js"

# The reference categorical palette (dataviz references/palette.md): slot order
# is what keeps adjacent series apart for color-blind readers; light and dark are
# each validated against their own surface.
SLOTS = {
    1: ("#2a78d6", "#3987e5"),  # blue
    2: ("#eb6834", "#d95926"),  # orange
    3: ("#1baf7a", "#199e70"),  # aqua
    4: ("#eda100", "#c98500"),  # yellow
    5: ("#e87ba4", "#d55181"),  # magenta
    6: ("#008300", "#008300"),  # green
    7: ("#4a3aa7", "#9085e9"),  # violet
    8: ("#e34948", "#e66767"),  # red
}
# Two shades of the blue and red slots, for a second level of identity on top of
# the first (a variant by hue family, a series within it by shade; a marker shape
# says it too). Validated as a set of four, all pairs (dataviz validate_palette.js
# --pairs all), light and dark each against its own surface: the lighter ones sit
# below 3:1 contrast, so charts using them carry a legend, markers and a table.
SHADES = {
    "blue-dark": ("#1c5cab", "#1762b6"),
    "blue-light": ("#6da7ec", "#5894e0"),
    "red-dark": ("#b42e2e", "#ac3036"),
    "red-light": ("#ef8f8e", "#df6867"),
}
SURFACES = {  # role -> (light, dark)
    "surface-0": ("#f6f5f2", "#121211"),
    "surface-1": ("#fcfcfb", "#1a1a19"),
    "text-primary": ("#0b0b0b", "#ffffff"),
    "text-secondary": ("#52514e", "#c3c2b7"),
    "text-muted": ("#7a7974", "#9a9990"),
    "grid": ("#e6e5e0", "#2e2e2b"),
    "rule": ("#d6d5cf", "#3a3a37"),
}


@dataclasses.dataclass(frozen=True)
class Series:
    """One line or set of bars: its name (legend and direct label), its points,
    and its categorical slot (1-8, fixed per entity: a variant keeps its slot in
    every chart, whichever others are shown)."""

    name: str
    x: Sequence[Any]
    y: Sequence[float | int | None]
    slot: int = 1
    hover: Sequence[str] | None = None  # one line per point, added to the tooltip
    shade: str | None = None  # a SHADES name instead of the slot's color
    symbol: str = "circle"  # marker shape (Plotly's names): a second encoding beside color

    def __post_init__(self) -> None:
        if self.shade is not None and self.shade not in SHADES:
            raise ValueError(f"shade {self.shade!r}: one of {', '.join(SHADES)}")
        if self.slot not in SLOTS:
            raise ValueError(f"slot {self.slot}: 1-8 (a ninth series folds into 'Other' or a facet)")
        if len(self.x) != len(self.y):
            raise ValueError(f"{self.name}: {len(self.x)} x values, {len(self.y)} y values")


@dataclasses.dataclass(frozen=True)
class Marker:
    """An event on a chart's x axis: a dotted line at `x`, `label` above it, `text` on hover. A flagged one
    (something happened, nobody has said why yet) is labelled "?"."""

    x: Any
    label: str
    text: str = ""
    flagged: bool = False


@dataclasses.dataclass(frozen=True)
class Chart:
    """One chart, one y axis. `kind`: "line" (change along x) or "bar" (compare
    magnitudes; the series grouped side by side at each x)."""

    title: str
    series: Sequence[Series]
    x_title: str = ""
    y_title: str = ""
    kind: str = "line"
    log_x: bool = False
    x_categories: bool = False  # x values are labels, not numbers (bars by job, say)
    note: str = ""  # a line under the chart
    # Both axes from 0 to the same end, at the same scale: a point's height reads as a
    # share of its distance along (y is a part of x: rows left of rows to do, say).
    equal_axes: bool = False
    # A label at each line's end, its series' name: off where lines end close together
    # (the legend, markers and hover still name them).
    end_labels: bool = True
    # Lines between a series' points: off where they're separate measurements that
    # share an x (several things at each size), so markers alone.
    connect: bool = True
    x_dates: bool = False  # x values are dates ("2026-11-01"): a time axis
    markers: Sequence[Marker] = ()  # events along x: notes, deploys
    # SQL for the column beside the chart (Charts.side), run in the browser on the page's Data with `$cycle`
    # as the selected date (a DATE literal): what's behind the chart's points at that date.
    detail: str = ""

    def __post_init__(self) -> None:
        if self.kind not in ("line", "bar"):
            raise ValueError(f"kind {self.kind!r}: line or bar")
        if self.detail and not self.x_dates:
            raise ValueError("detail: a chart whose x is dates (the page selects a date)")
        if self.x_dates and (self.log_x or self.x_categories):
            raise ValueError("x_dates: a time axis, neither log nor categories")
        if self.equal_axes and (self.log_x or self.x_categories or self.kind != "line"):
            raise ValueError("equal_axes: a line chart with numeric, linear x (y is measured against it)")


@dataclasses.dataclass(frozen=True)
class Charts:
    """Charts under one heading, side by side where they fit (small multiples:
    the same measure for different things, so they share how they're read)."""

    heading: str
    charts: Sequence[Chart]
    text: str = ""
    # A column beside each chart, aligned with it: the selected date's values, its notes (markers) and the
    # chart's `detail` rows. Charts then stack one per row, wider than the page's text.
    side: bool = False
    row: int = 1  # with side: how many charts share a row and its column (two views of one thing, say)


@dataclasses.dataclass(frozen=True)
class Text:
    """Paragraphs (blank-line separated); **bold** and `code` inline."""

    text: str
    heading: str = ""


@dataclasses.dataclass(frozen=True)
class Fact:
    value: str
    label: str


@dataclasses.dataclass(frozen=True)
class Facts:
    """A row of headline numbers. With `dates` (a row per date), the page shows the selected date's, else
    `facts`."""

    facts: Sequence[Fact]
    dates: dict[str, Sequence[Fact]] = dataclasses.field(default_factory=dict)


@dataclasses.dataclass(frozen=True)
class Table:
    columns: Sequence[str]
    rows: Sequence[Sequence[Any]]
    heading: str = ""
    numeric: Sequence[int] = ()  # column indexes to right-align
    csv: str = ""  # a file name: a button that downloads the table as CSV
    text: str = ""
    # Rows per date: the page shows the selected date's (none: a line that says so), else `rows`.
    dates: dict[str, Sequence[Sequence[Any]]] = dataclasses.field(default_factory=dict)


@dataclasses.dataclass(frozen=True)
class Explorer:
    """Differences to browse, one group (a billing entity) at a time: `items` as
    an experiment's report has them (`differing`: [{group, merchant, diffs:
    {template: [row]}}], each row its keys, `only_in` if one side lacks it, and
    each compared field as {prod, fermenter}). Categories (template, side, the
    row's kind) on the left, their groups beside, a group's rows side by side."""

    items: Sequence[dict[str, Any]]
    heading: str = ""
    text: str = ""
    sides: tuple[str, str] = ("prod", "replay")  # how the page calls "prod" and "fermenter"


@dataclasses.dataclass(frozen=True)
class Bar:
    """One span on a Gantt: in row `row` of lane `lane`, from `start` to `end` along x. A bar that does
    work takes its thing's slot (`name` in the legend); a wait (`wait=True`) is drawn muted, whatever it is."""

    lane: str
    row: str
    start: float
    end: float
    name: str
    slot: int = 1
    wait: bool = False
    hover: str = ""
    date: str = ""  # on a Gantt by date: the date (a cycle) this bar belongs to

    def __post_init__(self) -> None:
        if self.slot not in SLOTS:
            raise ValueError(f"slot {self.slot}: 1-8")
        if self.end < self.start:
            raise ValueError(f"{self.lane}/{self.row}: ends ({self.end}) before it starts ({self.start})")


@dataclasses.dataclass(frozen=True)
class Gantt:
    """Spans of time, one lane per run and a row per thing in it, lanes stacked over one shared x axis
    (time since each run's own start, so runs line up and the shortest lane finished first)."""

    title: str
    bars: Sequence[Bar]
    heading: str = ""
    text: str = ""
    x_title: str = "seconds since start"
    wait_name: str = "waiting"  # The legend's name for the muted bars.
    note: str = ""
    # Bars for several dates (Bar.date), drawn one date at a time: the page's selected date, else `default`.
    # `{date}` in the title names the date drawn.
    default: str = ""
    x_unit: str = "s"  # what x counts, in the hover: "s", "h"


@dataclasses.dataclass(frozen=True)
class Data:
    """Tables for the page to read in the browser (Chart.detail), with DuckDB-Wasm.

    `files` maps a table to its Parquet files' URLs, relative to the page (hive partitions: their
    key=value directories become columns). DuckDB-Wasm loads when a date is first selected and
    range-reads only the row groups a query needs, so the page must be served over HTTP (GitHub
    Pages, or any static server), not opened as a file. Draws nothing.
    """

    files: dict[str, Sequence[str]]


Block = Text | Facts | Charts | Table | Explorer | Gantt | Data


@dataclasses.dataclass(frozen=True)
class Page:
    title: str
    blocks: Sequence[Block]
    subtitle: str = ""


# -- from markdown ---------------------------------------------------------------

_SLOT = re.compile(r"^\{\{\s*(\w+)\s*\}\}$")  # a line of its own: {{name}}
_VALUE = re.compile(r"\{(\w+)(:[^{}]*)?\}")  # inline: {name} or {name:,}


def markdown(text: str, values: dict[str, Any] | None = None, slots: dict[str, Any] | None = None) -> Page:
    """A page written as markdown, with the experiment's numbers and charts put in.

        # Title
        > the subtitle

        ## A heading
        Paragraphs, **bold**, *italic*, `code`, [links](url), lists, indented
        code: anything CommonMark has.
        Numbers from the report: {rows:,} rows, {runs_after} run.

        ## Rows one run left behind
        Text here goes above the charts.
        {{missed}}

    A `{{name}}` line puts `slots[name]` there: a Chart or a list of them (shown
    under the section's heading and text), or a Table. `{name}` and `{name:spec}`
    put `values[name]` in, formatted as str.format would; any other braces stay
    as they are. A name that isn't given is an error, so a typo can't slip
    through to the page."""
    values, slots = values or {}, slots or {}

    def fill(line: str) -> str:
        def one(m: re.Match) -> str:
            if m.group(1) not in values:
                raise KeyError(f"the page's markdown asks for {{{m.group(1)}}}, which the page doesn't give: "
                               f"it gives {', '.join(sorted(values)) or 'none'}")  # fmt: skip
            return format(values[m.group(1)], (m.group(2) or ":")[1:])

        return _VALUE.sub(one, line)

    title, subtitle = "", ""
    blocks: list[Block] = []
    heading, lines = "", []
    used: set[str] = set()

    def flush() -> None:
        nonlocal heading, lines
        body = "\n".join(lines).strip("\n")
        if heading or body.strip():
            blocks.append(Text(body, heading=heading))
        heading, lines = "", []

    for raw in text.splitlines():
        line = raw.rstrip()
        if line.startswith("# ") and not title and not blocks and not heading:
            title = fill(line[2:].strip())
        elif line.startswith("> ") and title and not subtitle and not blocks and not heading and not lines:
            subtitle = fill(line[2:].strip())
        elif line.startswith("## "):
            flush()
            heading = fill(line[3:].strip())
        elif m := _SLOT.match(line.strip()):
            name = m.group(1)
            if name not in slots:
                raise KeyError(f"the page's markdown places {{{{{name}}}}}, which the page doesn't give: "
                               f"it gives {', '.join(sorted(slots)) or 'none'}")  # fmt: skip
            used.add(name)
            slot = slots[name]
            body = "\n".join(lines).strip("\n")
            if isinstance(slot, Table):
                flush()
                blocks.append(slot)
            else:
                charts = [slot] if isinstance(slot, Chart) else list(slot)
                blocks.append(Charts(heading, charts, text=body))
                heading, lines = "", []
        else:
            lines.append(fill(line))
    flush()
    if missing := set(slots) - used:
        raise KeyError(f"the page's markdown doesn't place {', '.join('{{' + n + '}}' for n in sorted(missing))}")
    return Page(title=title, blocks=blocks, subtitle=subtitle)


# -- rendering -----------------------------------------------------------------


# CommonMark, with raw HTML escaped: the page's words are text, never markup of their own.
_MD = MarkdownIt("commonmark", {"html": False})


def _inline(text: str) -> str:
    return _MD.renderInline(text)


def _paragraphs(text: str) -> str:
    return _MD.render(text)


def _cell(v: Any) -> str:
    if isinstance(v, bool):
        return "yes" if v else "no"
    if isinstance(v, int):
        return f"{v:,}"
    if isinstance(v, float):
        return f"{v:,.1f}"
    return html.escape("" if v is None else str(v))


def _chart_spec(chart: Chart) -> dict:
    return {
        "title": chart.title,
        "kind": chart.kind,
        "x_title": chart.x_title,
        "y_title": chart.y_title,
        "log_x": chart.log_x,
        "x_categories": chart.x_categories,
        "equal_axes": chart.equal_axes,
        "end_labels": chart.end_labels,
        "connect": chart.connect,
        "x_dates": chart.x_dates,
        "detail": chart.detail,
        "markers": [dataclasses.asdict(m) for m in chart.markers],
        "series": [
            {
                "name": s.name,
                "x": list(s.x),
                "y": list(s.y),
                "slot": s.slot,
                "shade": s.shade,
                "symbol": s.symbol,
                "hover": list(s.hover) if s.hover is not None else None,
            }
            for s in chart.series
        ],  # fmt: skip
    }


def _block(block: Block, charts: list[dict]) -> str:
    if isinstance(block, Text):
        head = f"<h2>{_inline(block.heading)}</h2>" if block.heading else ""
        return f"<section>{head}{_paragraphs(block.text)}</section>"
    if isinstance(block, Facts):
        tiles = "".join(
            f'<div class="fact"><div class="fact-value">{_inline(f.value)}</div>'
            f'<div class="fact-label">{_inline(f.label)}</div></div>'
            for f in block.facts
        )
        if not block.dates:
            return f'<section class="facts">{tiles}</section>'
        dates = {d: [[_inline(f.value), _inline(f.label)] for f in fs] for d, fs in block.dates.items()}
        data = json.dumps(dates).replace("<", "\\u003c")
        return (f'<section class="facts dated">{tiles}<script type="application/json" class="facts-data">{data}'
                "</script></section>")  # fmt: skip
    if isinstance(block, Charts):
        figs, row = [], []
        step = block.row if block.side else 1
        for at, chart in enumerate(block.charts):
            charts.append(_chart_spec(chart))
            row.append(len(charts) - 1)
            note = f'<p class="note">{_inline(chart.note)}</p>' if chart.note else ""
            square = " square" if chart.equal_axes else " tall" if len(chart.series) > 2 and not block.side else ""
            figs.append(f'<figure><div class="chart{square}" data-chart="{len(charts) - 1}" role="img" '
                        f'aria-label="{html.escape(chart.title)}"></div>{note}</figure>')  # fmt: skip
            if block.side and (len(row) == step or at == len(block.charts) - 1):
                n, ids = len(row), ",".join(map(str, row))
                cells = "".join(figs[-n:])
                del figs[-n:]
                figs.append(f'<div class="with-side" style="--row: {n}">{cells}<aside class="side" data-side="{ids}">'
                            '<div class="side-empty">Click a point, or a note above a chart, to select a cycle.'
                            "</div></aside></div>")  # fmt: skip
                row = []
        text = _paragraphs(block.text) if block.text else ""
        layout = "sides" if block.side else "grid"
        wide = ' class="wide"' if block.side else ""
        body = "".join(figs)
        return f'<section{wide}><h2>{_inline(block.heading)}</h2>{text}<div class="{layout}">{body}</div></section>'
    if isinstance(block, Table):
        num = set(block.numeric)

        def cls(i: int) -> str:
            return ' class="num"' if i in num else ""

        head = "".join(f"<th{cls(i)}>{_inline(c)}</th>" for i, c in enumerate(block.columns))
        body = "".join(
            "<tr>" + "".join(f"<td{cls(i)}>{_cell(v)}</td>" for i, v in enumerate(r)) + "</tr>" for r in block.rows
        )
        title = f"<h2>{_inline(block.heading)}</h2>" if block.heading else ""
        table = f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>"
        if block.dates:
            dated = {d: ["<tr>" + "".join(f"<td{cls(i)}>{_cell(v)}</td>" for i, v in enumerate(r)) + "</tr>"
                         for r in rs] for d, rs in block.dates.items()}  # fmt: skip
            data = json.dumps(dated).replace("<", "\\u003c")
            table += f'<script type="application/json" class="table-dates">{data}</script>'
        text = _paragraphs(block.text) if block.text else ""
        csv = (f'<button class="csv" data-file="{html.escape(block.csv)}">download CSV</button>'
               if block.csv else "")  # fmt: skip
        dated = ' class="dated-table"' if block.dates else ""
        return f'<section{dated}>{title}{text}{csv}<div class="table-wrap">{table}</div></section>'
    if isinstance(block, Gantt):
        per_date: dict[str, set[tuple[str, str]]] = {}
        for b in block.bars:
            per_date.setdefault(b.date, set()).add((b.lane, b.row))
        rows = per_date.get(block.default) or max(per_date.values(), key=len, default=set())  # the date drawn first
        charts.append({
            "kind": "gantt", "title": block.title, "x_title": block.x_title, "wait_name": block.wait_name,
            "bars": [dataclasses.asdict(b) for b in block.bars], "default": block.default, "x_unit": block.x_unit,
        })  # fmt: skip
        title = f"<h2>{_inline(block.heading)}</h2>" if block.heading else ""
        text = _paragraphs(block.text) if block.text else ""
        note = f'<p class="note">{_inline(block.note)}</p>' if block.note else ""
        height = 140 + 22 * len(rows)
        return (f'<section>{title}{text}<figure><div class="chart" style="height:{height}px" '
                f'data-chart="{len(charts) - 1}" role="img" aria-label="{html.escape(block.title)}"></div>'
                f"{note}</figure></section>")  # fmt: skip
    if isinstance(block, Data):
        data = json.dumps({k: list(v) for k, v in block.files.items()}).replace("<", "\\u003c")
        return f'<script type="application/json" id="page-data">{data}</script>'
    if isinstance(block, Explorer):
        title = f"<h2>{_inline(block.heading)}</h2>" if block.heading else ""
        text = _paragraphs(block.text) if block.text else ""
        data = json.dumps({"items": list(block.items), "sides": list(block.sides)}).replace("<", "\\u003c")
        return (f'<section class="explorer">{title}{text}<div class="ex-panes">'
                '<div class="ex-pane"><div class="ex-head">Categories</div><div class="ex-body ex-cats"></div></div>'
                '<div class="ex-pane"><div class="ex-head"><input class="ex-filter" placeholder="filter merchants">'
                '<button class="ex-copy" title="Copy the listed merchants\' uuids, one per line">copy</button></div>'
                '<div class="ex-body ex-groups"></div></div>'
                '<div class="ex-pane ex-wide"><div class="ex-head ex-title">Select a merchant</div>'
                '<div class="ex-body ex-detail"></div></div></div>'
                f'<script type="application/json" class="explorer-data">{data}</script></section>')  # fmt: skip
    raise TypeError(f"not a page block: {block!r}")


def _vars(mode: int) -> str:
    roles = [f"--{k}: {v[mode]};" for k, v in SURFACES.items()]
    slots = [f"--series-{k}: {v[mode]};" for k, v in SLOTS.items()]
    shades = [f"--shade-{k}: {v[mode]};" for k, v in SHADES.items()]
    return " ".join(roles + slots + shades)


CSS = """
.explorer { width: min(1500px, calc(100vw - 32px)); margin-left: 50%; transform: translateX(-50%); }
.ex-panes { display: grid; grid-template-columns: minmax(220px, 1.1fr) minmax(200px, 1fr) minmax(320px, 2.4fr);
  gap: 8px; height: 72vh; min-height: 420px; }
@media (max-width: 860px) { .ex-panes { grid-template-columns: 1fr; height: auto; }
  .ex-body { max-height: 50vh; } }
.ex-pane { display: flex; flex-direction: column; min-height: 0; background: var(--surface-1);
  border: 1px solid var(--rule); border-radius: 8px; overflow: hidden; }
.ex-head { display: flex; gap: 6px; align-items: center; padding: 8px 10px; border-bottom: 1px solid var(--rule);
  font-weight: 600; font-size: 13px; color: var(--text-secondary); }
.ex-body { overflow: auto; flex: 1; min-height: 0; font-size: 13px; }
.ex-filter { flex: 1; min-width: 0; font: inherit; font-weight: 400; padding: 3px 6px; border-radius: 4px;
  border: 1px solid var(--rule); background: var(--surface-0); color: var(--text-primary); }
.ex-copy { font: inherit; font-size: 12px; padding: 3px 8px; border-radius: 4px; cursor: pointer;
  border: 1px solid var(--rule); background: var(--surface-0); color: var(--text-secondary); }
.ex-item { display: flex; justify-content: space-between; gap: 8px; padding: 6px 10px; cursor: pointer;
  border-bottom: 1px solid var(--grid); }
.ex-item:hover { background: var(--grid); }
.ex-item.on { background: var(--grid); box-shadow: inset 3px 0 0 var(--series-1); }
.ex-item .n { color: var(--text-muted); font-variant-numeric: tabular-nums; }
.ex-mono { font: 12px ui-monospace, SFMono-Regular, Menlo, monospace; }
.ex-tag { font-size: 11px; padding: 0 6px; border-radius: 9px; border: 1px solid var(--rule); white-space: nowrap; }
.ex-tag.prod { color: var(--series-1); border-color: var(--series-1); }
.ex-tag.fermenter { color: var(--series-2); border-color: var(--series-2); }
.ex-detail table { width: 100%; border-collapse: collapse; margin: 0 0 14px; }
.ex-detail th, .ex-detail td { text-align: left; padding: 4px 8px; border-bottom: 1px solid var(--grid);
  vertical-align: top; }
.ex-detail th { color: var(--text-muted); font-weight: 500; font-size: 12px; }
.ex-detail h3 { font-size: 13px; margin: 12px 10px 4px; }
.ex-detail .num { text-align: right; font-variant-numeric: tabular-nums; }
.ex-detail .diff { font-weight: 600; color: var(--text-primary); }
.ex-detail .none { color: var(--text-muted); }
.ex-empty { padding: 12px 10px; color: var(--text-muted); }
* { box-sizing: border-box; }
.viz-root { color-scheme: light; LIGHT }
@media (prefers-color-scheme: dark) { :root:where(:not([data-theme="light"])) .viz-root { color-scheme: dark; DARK } }
:root[data-theme="dark"] .viz-root { color-scheme: dark; DARK }
body { margin: 0; }
.viz-root { background: var(--surface-0); color: var(--text-primary); min-height: 100vh;
  font: 15px/1.55 -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif; }
main { max-width: 1080px; margin: 0 auto; padding: 32px 16px 64px; }
h1 { font-size: 26px; line-height: 1.25; margin: 0 0 6px; }
.subtitle { color: var(--text-secondary); margin: 0 0 24px; }
h2 { font-size: 18px; margin: 32px 0 8px; }
p { margin: 0 0 10px; max-width: 72ch; color: var(--text-secondary); }
ul, ol { margin: 0 0 10px; padding-left: 22px; max-width: 72ch; color: var(--text-secondary); }
li { margin: 0 0 4px; }
a { color: inherit; text-decoration: underline; text-underline-offset: 2px; }
code { font: 13px ui-monospace, SFMono-Regular, Menlo, monospace; background: var(--surface-1);
  border: 1px solid var(--rule); border-radius: 4px; padding: 0 4px; color: var(--text-primary); }
pre { margin: 0 0 10px; padding: 10px 12px; overflow-x: auto; background: var(--surface-1);
  border: 1px solid var(--rule); border-radius: 6px; }
pre code { background: none; border: 0; padding: 0; white-space: pre; }
strong { color: var(--text-primary); }
.facts { display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 12px; margin-top: 16px; }
.fact { background: var(--surface-1); border: 1px solid var(--rule); border-radius: 8px; padding: 14px 16px; }
.fact-value { font-size: 26px; font-weight: 600; font-variant-numeric: tabular-nums; }
.fact-label { color: var(--text-secondary); font-size: 13px; }
.grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(320px, 1fr)); gap: 12px; }
figure { margin: 0; background: var(--surface-1); border: 1px solid var(--rule); border-radius: 8px;
  padding: 8px; min-width: 0; }
.chart { width: 100%; height: 300px; }
.chart.square { height: 380px; }
.chart.tall { height: 400px; }
.note { font-size: 12px; color: var(--text-muted); margin: 4px 8px; }
.table-wrap { overflow-x: auto; background: var(--surface-1); border: 1px solid var(--rule); border-radius: 8px; }
table { border-collapse: collapse; width: 100%; font-size: 13px; font-variant-numeric: tabular-nums; }
th, td { padding: 6px 10px; border-bottom: 1px solid var(--grid); text-align: left; white-space: nowrap; }
th { color: var(--text-secondary); font-weight: 600; }
td.num, th.num { text-align: right; }
tbody tr:last-child td { border-bottom: 0; }
footer { margin-top: 40px; font-size: 12px; color: var(--text-muted); }
button.csv { font: inherit; font-size: 12px; padding: 3px 10px; margin: 0 0 8px; border-radius: 4px; cursor: pointer;
  border: 1px solid var(--rule); background: var(--surface-1); color: var(--text-secondary); }
.wide { width: min(1500px, calc(100vw - 32px)); margin-left: 50%; transform: translateX(-50%); }
.sides { display: flex; flex-direction: column; gap: 12px; }
.with-side { display: grid; grid-template-columns: repeat(var(--row, 1), minmax(0, 1fr)) minmax(280px, 1fr);
  gap: 12px; }
@media (max-width: 860px) { .with-side { grid-template-columns: 1fr; } }
.side { background: var(--surface-1); border: 1px solid var(--rule); border-radius: 8px; padding: 8px 10px;
  height: 318px; overflow: auto; font-size: 13px; }
.side h3 { font-size: 13px; margin: 0 0 6px; }
.side .side-empty, .side .status { color: var(--text-muted); font-size: 12px; }
.side .vals { margin: 0 0 8px; }
.side .vals div { display: flex; justify-content: space-between; gap: 8px; font-variant-numeric: tabular-nums; }
.side .vals div.hint { display: block; color: var(--text-muted); font-size: 12px; margin: 0 0 4px; }
.side .side-chart { color: var(--text-secondary); font-weight: 600; font-size: 12px; margin: 6px 0 2px; }
.side .notes { margin: 0 0 8px; padding: 0; list-style: none; }
.side .notes li { margin: 0 0 4px; color: var(--text-secondary); }
.side .notes li.flagged { color: var(--series-8); }
.side table { font-size: 12px; }
.side th, .side td { padding: 3px 6px; }
.tip { position: fixed; z-index: 10; max-width: min(460px, 90vw); max-height: 60vh; overflow: auto; display: none;
  background: var(--surface-1); color: var(--text-primary); border: 1px solid var(--rule); border-radius: 6px;
  padding: 8px 10px; font-size: 13px; line-height: 1.45; box-shadow: 0 4px 16px rgba(0, 0, 0, 0.18); }
.tip p { margin: 0 0 6px; color: var(--text-primary); }
"""

JS = """
const CHARTS = JSON.parse(document.getElementById('charts').textContent);
const root = document.querySelector('.viz-root');
const css = (name) => getComputedStyle(root).getPropertyValue(name).trim();
const fmt = (v) => typeof v === 'number' ? v.toLocaleString(undefined, {maximumFractionDigits: 1}) : v;

function drawGantt(el, spec) {
  const ink = css('--text-primary'), ink2 = css('--text-secondary'), grid = css('--grid'), surface = css('--surface-1');
  // By date: the page's selected date's bars, else the default date's.
  const dates = new Set(spec.bars.map((b) => b.date));
  const date = spec.default ? (selected && dates.has(selected) ? selected : spec.default) : '';
  const all = spec.default ? spec.bars.filter((b) => b.date === date) : spec.bars;
  const missing = spec.default && selected && !dates.has(selected) ? ` (nothing stored for ${selected})` : '';
  const u = spec.x_unit || 's';
  // One trace per legend entry: the waits (muted), then each thing that works, in slot order.
  const groups = new Map();
  for (const b of all) {
    const key = b.wait ? '~wait' : b.name;
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(b);
  }
  const keys = [...groups.keys()].sort((a, b) => a === '~wait' ? -1 : b === '~wait' ? 1
    : groups.get(a)[0].slot - groups.get(b)[0].slot);
  const traces = keys.map((key) => {
    const bars = groups.get(key), wait = key === '~wait';
    const color = wait ? css('--text-muted') : css('--series-' + bars[0].slot);
    const text = bars.map((b) => `<b>${b.lane} · ${b.row}</b><br>${wait ? spec.wait_name : b.name}`
      + `<br>${fmt(b.start)} – ${fmt(b.end)} ${u} (${fmt(b.end - b.start)} ${u})` + (b.hover ? '<br>' + b.hover : ''));
    return {type: 'bar', orientation: 'h', name: wait ? spec.wait_name : key,
      y: [bars.map((b) => b.lane), bars.map((b) => b.row)], x: bars.map((b) => b.end - b.start),
      base: bars.map((b) => b.start), text, hovertemplate: '%{text}<extra></extra>', textposition: 'none',
      marker: {color, opacity: wait ? 0.35 : 1, line: {color: surface, width: 1}}};
  });
  // Rows in the order the page gave them (Plotly would order them by the first trace naming each): an
  // invisible bar per row comes first. Every other lane gets a faint band behind it, to tell lanes apart.
  const rows = [], seen = new Set();
  for (const b of all) {
    const k = b.lane + '\u0000' + b.row;
    if (!seen.has(k)) { seen.add(k); rows.push(b); }
  }
  traces.unshift({type: 'bar', orientation: 'h', y: [rows.map((b) => b.lane), rows.map((b) => b.row)],
    x: rows.map(() => 0), base: rows.map(() => 0), marker: {opacity: 0}, showlegend: false, hoverinfo: 'skip'});
  el.style.height = (140 + 22 * rows.length) + 'px';  // as tall as this date's rows, as the page first sized it
  const lanes = [...new Set(rows.map((b) => b.lane))];
  const shapes = lanes.flatMap((lane, i) => {
    if (i % 2) return [];
    const at = rows.flatMap((b, j) => b.lane === lane ? [j] : []);
    return [{type: 'rect', layer: 'below', xref: 'paper', x0: 0, x1: 1, yref: 'y',
             y0: Math.min(...at) - 0.5, y1: Math.max(...at) + 0.5, line: {width: 0},
             fillcolor: 'rgba(124, 92, 214, 0.10)'}];
  });
  const axis = {color: ink2, gridcolor: grid, zerolinecolor: grid, linecolor: grid, tickfont: {size: 11},
                automargin: true};
  Plotly.react(el, traces, {
    shapes,
    title: {text: spec.title.replaceAll('{date}', date) + missing, font: {size: 14, color: ink}, x: 0.02,
            xanchor: 'left'},
    paper_bgcolor: surface, plot_bgcolor: surface, font: {color: ink2},
    margin: {t: 64, r: 16, b: 48, l: 56}, barmode: 'overlay', bargap: 0.25,
    xaxis: {...axis, title: {text: spec.x_title, font: {size: 12}}, rangemode: 'tozero', showgrid: true},
    yaxis: {...axis, type: 'multicategory', autorange: 'reversed', showgrid: false},
    // Above the plot, opposite the title: below it, a fraction of the plot's height lands on the x axis's title
    // once the chart is tall (a lane per arm, a row per group).
    legend: {orientation: 'h', x: 1, xanchor: 'right', y: 1.0, yanchor: 'bottom', font: {size: 12, color: ink2}},
    hovermode: 'closest', hoverlabel: {bgcolor: surface, bordercolor: grid, font: {color: ink}},
  }, {displayModeBar: false, responsive: true});
}

function draw(el, spec) {
  if (spec.kind === 'gantt') return drawGantt(el, spec);
  const ink = css('--text-primary'), ink2 = css('--text-secondary'), grid = css('--grid'), surface = css('--surface-1');
  const traces = spec.series.map((s) => {
    const color = css(s.shade ? '--shade-' + s.shade : '--series-' + s.slot);
    const hover = s.x.map((x, i) => `<b>${s.name}</b><br>${spec.x_title || 'x'}: ${fmt(x)}`
      + `<br>${spec.y_title || 'y'}: ${fmt(s.y[i])}` + (s.hover ? '<br>' + s.hover[i] : ''));
    const t = {name: s.name, x: s.x, y: s.y, text: hover, hovertemplate: '%{text}<extra></extra>'};
    if (spec.kind === 'bar') {
      return {...t, type: 'bar', marker: {color, line: {color: surface, width: 2}}};
    }
    // Lines: 2px, 8px markers with a surface ring; the last point labelled with the series name.
    const labels = s.x.map((_, i) => spec.end_labels && i === s.x.length - 1 ? s.name : '');
    const mode = (spec.connect ? 'lines+markers' : 'markers') + (spec.end_labels ? '+text' : '');
    return {...t, type: 'scatter', mode,
      line: {color, width: 2}, marker: {color, size: 8, symbol: s.symbol, line: {color: surface, width: 2}},
      texttemplate: labels, textposition: 'middle right', textfont: {color: ink2, size: 12}, cliponaxis: false};
  });
  const axis = {color: ink2, gridcolor: grid, zerolinecolor: grid, linecolor: grid,
                tickfont: {size: 11}, automargin: true};
  const layout = {
    title: {text: spec.title, font: {size: 14, color: ink}, x: 0.02, xanchor: 'left'},
    paper_bgcolor: surface, plot_bgcolor: surface, font: {color: ink2},
    margin: {t: 40, r: spec.kind === 'line' && spec.end_labels ? 64 : 16, b: 48, l: 56},
    xaxis: {...axis, title: {text: spec.x_title, font: {size: 12}}, showgrid: false,
            type: spec.x_categories ? 'category' : spec.x_dates ? 'date' : (spec.log_x ? 'log' : 'linear')},
    yaxis: {...axis, title: {text: spec.y_title, font: {size: 12}}, rangemode: 'tozero'},
    // Below the plot, from its top down: however many lines its entries wrap to.
    legend: {orientation: 'h', x: 0, xanchor: 'left', y: -0.2, yanchor: 'top', font: {size: 12, color: ink2}},
    showlegend: spec.series.length > 1, barmode: 'group', bargap: 0.3, barcornerradius: 4,
    hovermode: spec.kind === 'line' ? 'x unified' : 'closest',
    hoverlabel: {bgcolor: surface, bordercolor: grid, font: {color: ink}},
  };
  if (!spec.x_categories && !spec.log_x && !spec.x_dates) layout.xaxis.rangemode = 'tozero';
  // Events along x: a dotted line each, labelled above the plot; "?" for one nobody has explained yet. Their
  // text shows in the page's own tooltip (Plotly's is clipped to the plot), and a click selects their date.
  const marks = spec.markers || [];
  layout.shapes = shapes(spec);
  layout.annotations = marks.map((m) => ({xref: 'x', yref: 'paper', x: m.x, y: 1, yanchor: 'bottom',
    text: m.flagged ? '?' : m.label, showarrow: false, captureevents: true,
    font: {size: 11, color: m.flagged ? css('--series-8') : ink2}}));
  if (marks.length) layout.margin.t = 56;
  // A wild outlier (far above the rest: past the upper quartile by 3 interquartile ranges, and over 10x the
  // median) would flatten everything else: scale to the rest, and label where it leaves the top.
  const wild = spec.kind === 'line' && !spec.equal_axes ? outliers(spec.series) : null;
  if (wild) {
    layout.yaxis = {...layout.yaxis, range: [0, wild.top], rangemode: undefined};
    for (const o of wild.points) {
      layout.annotations.push({xref: 'x', yref: 'y', x: o.x, y: wild.top, yanchor: 'top', showarrow: false,
        text: `↑ ${fmt(o.y)}`, font: {size: 11, color: css(o.color)}, bgcolor: surface});
    }
  }
  if (spec.log_x) layout.xaxis.tickvals = [...new Set(spec.series.flatMap((s) => s.x))];
  if (spec.equal_axes) {
    // One scale for both: 0 to the largest x (or y), and a unit up the same length as a unit along.
    const top = Math.max(...spec.series.flatMap((s) => [...s.x, ...s.y])) * 1.05;
    layout.xaxis = {...layout.xaxis, range: [0, top], rangemode: undefined, constrain: 'domain'};
    layout.yaxis = {...layout.yaxis, range: [0, top], rangemode: undefined, scaleanchor: 'x', scaleratio: 1,
                    constrain: 'domain'};
    layout.xaxis.showgrid = true;
  }
  Plotly.react(el, traces, layout, {displayModeBar: false, responsive: true});
  if (spec.x_dates && !el.dataset.bound) {
    el.dataset.bound = '1';
    el.on('plotly_click', (ev) => { const p = ev.points && ev.points[0]; if (p) select(String(p.x).slice(0, 10)); });
    el.on('plotly_clickannotation', (ev) => select(String(marks[ev.index].x).slice(0, 10)));
    el.addEventListener('mousemove', (ev) => {
      const g = ev.target.closest && ev.target.closest('g.annotation');
      const m = g && marks[+g.getAttribute('data-index')];
      if (m) showTip(ev, m); else hideTip();
    });
    el.addEventListener('mouseleave', hideTip);
  }
}

// The points far above the rest, and the top that fits the rest: null when there are none (or too few to tell).
function outliers(series) {
  const ys = series.flatMap((s) => s.y.filter((y) => typeof y === 'number' && isFinite(y))).sort((a, b) => a - b);
  if (ys.length < 4) return null;
  const q = (p) => ys[Math.min(ys.length - 1, Math.floor(p * (ys.length - 1)))];
  const fence = Math.max(q(0.75) + 3 * (q(0.75) - q(0.25)), 10 * q(0.5));
  if (!(fence > 0)) return null;  // mostly zeros: nothing to scale to
  const points = series.flatMap((s) => s.x.flatMap((x, i) => typeof s.y[i] === 'number' && s.y[i] > fence
    ? [{x, y: s.y[i], color: s.shade ? '--shade-' + s.shade : '--series-' + s.slot}] : []));
  if (!points.length) return null;
  const rest = ys.filter((y) => y <= fence);
  return {points, top: (rest.length ? rest[rest.length - 1] : fence) * 1.15};
}

// -- one selected date for the whole page, kept in the URL (#cycle=2026-11-01) ----------------------------

let selected = new URLSearchParams(location.hash.slice(1)).get('cycle');

function shapes(spec) {
  const ink2 = css('--text-secondary');
  const out = (spec.markers || []).map((m) => ({type: 'line', xref: 'x', yref: 'paper', x0: m.x, x1: m.x, y0: 0,
    y1: 1, line: {color: m.flagged ? css('--series-8') : ink2, width: 1, dash: 'dot'}, layer: 'below'}));
  if (spec.x_dates && selected) {
    out.push({type: 'line', xref: 'x', yref: 'paper', x0: selected, x1: selected, y0: 0, y1: 1,
              line: {color: css('--text-primary'), width: 2}, layer: 'below'});
  }
  return out;
}

function select(cycle) {
  selected = cycle;
  history.replaceState(null, '', '#' + new URLSearchParams({cycle}));
  document.querySelectorAll('[data-chart]').forEach((el) => {
    const spec = CHARTS[+el.dataset.chart];
    if (spec.x_dates) Plotly.relayout(el, {shapes: shapes(spec)});
    if (spec.kind === 'gantt' && spec.default) drawGantt(el, spec);
  });
  document.querySelectorAll('.facts.dated').forEach((block) => {
    const rows = JSON.parse(block.querySelector('.facts-data').textContent)[cycle];
    if (!rows) return;  // nothing for that date: keep what's shown
    block.querySelectorAll('.fact').forEach((tile, i) => {
      if (!rows[i]) return;
      tile.querySelector('.fact-value').innerHTML = rows[i][0];
      tile.querySelector('.fact-label').innerHTML = rows[i][1];
    });
  });
  document.querySelectorAll('.dated-table').forEach((block) => {
    const rows = JSON.parse(block.querySelector('.table-dates').textContent)[cycle];
    const cols = block.querySelectorAll('thead th').length;
    block.querySelector('tbody').innerHTML = rows && rows.length ? rows.join('')
      : `<tr><td colspan="${cols}">Nothing recorded for ${esc(cycle)}.</td></tr>`;
  });
  document.querySelectorAll('[data-side]').forEach((side) =>
    fillSide(side, side.dataset.side.split(',').map((i) => CHARTS[+i])));
}

const esc = (v) => String(typeof v === 'bigint' ? v.toString() : v ?? '')
  .replace(/[&<>"]/g, (c) => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;'}[c]));

// Beside a row of charts: each one's values at the selected date, that date's notes (the first chart's), and
// the detail rows of the first chart that has them.
async function fillSide(side, specs) {
  if (!selected) return;
  const at = (x) => String(x).slice(0, 10) === selected;
  const spec = specs.find((s) => s.detail) || specs[0];
  const notes = (specs[0].markers || []).filter((m) => at(m.x));
  // Charts in a row that share a prefix ("Summarize: minutes", "Summarize: per fee summary") are headed by it
  // once and named by the rest; others by their whole title.
  const parts = specs.map((c) => c.title.split(': '));
  const prefix = specs.length > 1 && parts.every((p) => p.length > 1 && p[0] === parts[0][0]) ? parts[0][0] : '';
  let out = `<h3>${esc(selected)}${prefix ? ' · ' + esc(prefix) : ''}</h3>`;
  const said = new Set();  // a run's detail once, though both charts in a row carry it
  for (const [k, c] of specs.entries()) {
    const vals = c.series.flatMap((s) => s.x.flatMap((x, i) => at(x) ? [[s.name, s.y[i], s.hover && s.hover[i]]] : []));
    if (!vals.length) continue;
    const name = prefix ? parts[k].slice(1).join(': ') : c.title;
    out += `<div class="side-chart">${esc(name)}</div><div class="vals">` + vals.map(([n, v, h]) =>
      `<div><span>${esc(n)}</span><span>${v === null || v === undefined ? 'none' : esc(fmt(v)) + ' ' + esc(c.y_title)}`
      + '</span></div>' + (h && !said.has(n + h) && said.add(n + h) ? `<div class="hint">${esc(h)}</div>` : ''))
      .join('') + '</div>';
  }
  if (!out.includes('class="vals"')) out += '<div class="status">Nothing on this date.</div>';
  if (notes.length) {
    out += '<ul class="notes">' + notes.flatMap((m) => (m.text || m.label).split('<br>').map((t) =>
      `<li class="${m.flagged && t.includes('(unexplained)') ? 'flagged' : ''}">${esc(t)}</li>`)).join('') + '</ul>';
  }
  if (spec.detail) out += '<div class="status reading">Reading what each run reported…</div><div class="rows"></div>';
  side.innerHTML = out;
  if (!spec.detail) return;
  const want = selected;
  const status = side.querySelector('.reading'), rows = side.querySelector('.rows');
  try {
    const conn = await duckConn();
    const res = await conn.query(spec.detail.replaceAll('$cycle', `DATE '${want}'`));
    if (want !== selected) return;  // another date was picked meanwhile
    const cols = res.schema.fields.map((f) => f.name), data = res.toArray().map((r) => r.toJSON());
    status.remove();
    rows.innerHTML = data.length ? `<table><thead><tr>${cols.map((c) => `<th>${esc(c)}</th>`).join('')}</tr>`
      + '</thead><tbody>' + data.map((r) => `<tr>${cols.map((c) => `<td>${esc(r[c])}</td>`).join('')}</tr>`).join('')
      + '</tbody></table>' : '<div class="status">No runs recorded.</div>';
  } catch (e) {
    status.textContent = location.protocol === 'file:' ? 'Serve this page over HTTP to read its data.'
      : `Couldn't read it: ${e.message || e}`;
  }
}

// The page's own tooltip, for a note: as tall as its text needs (to most of the window, then it scrolls).
const tip = document.createElement('div');
tip.className = 'tip';
root.appendChild(tip);
function showTip(ev, m) {
  tip.innerHTML = (m.text || m.label).split('<br>').map((t) => `<p>${esc(t)}</p>`).join('')
    + '<p class="note">Click to select this cycle.</p>';
  tip.style.display = 'block';
  const r = tip.getBoundingClientRect();
  tip.style.left = Math.max(8, Math.min(ev.clientX + 12, innerWidth - r.width - 8)) + 'px';
  tip.style.top = Math.max(8, Math.min(ev.clientY + 12, innerHeight - r.height - 8)) + 'px';
}
function hideTip() { tip.style.display = 'none'; }

// The page's Parquet, read in the browser: DuckDB-Wasm, loaded when first needed, fetches only the row
// groups a query needs (as slow_logs_viz does).
const DUCKDB_ESM = 'https://cdn.jsdelivr.net/npm/@duckdb/duckdb-wasm@1.29.0/+esm';
let duck = null;
function duckConn() {
  if (duck) return duck;
  const files = JSON.parse((document.getElementById('page-data') || {textContent: '{}'}).textContent);
  duck = (async () => {
    const duckdb = await import(DUCKDB_ESM);
    const bundle = await duckdb.selectBundle(duckdb.getJsDelivrBundles());
    const workerUrl = URL.createObjectURL(new Blob([`importScripts("${bundle.mainWorker}");`],
                                                   {type: 'text/javascript'}));
    const db = new duckdb.AsyncDuckDB(new duckdb.ConsoleLogger(), new Worker(workerUrl));
    await db.instantiate(bundle.mainModule, bundle.pthreadWorker);
    URL.revokeObjectURL(workerUrl);
    const conn = await db.connect();
    for (const [name, urls] of Object.entries(files)) {
      for (const u of urls) {
        await db.registerFileURL(u, new URL(u, location.href).href, duckdb.DuckDBDataProtocol.HTTP, false);
      }
      const list = urls.map((u) => `'${u.replace(/'/g, "''")}'`).join(', ');
      await conn.query(`CREATE VIEW _${name} AS SELECT * FROM read_parquet([${list}], `
                       + 'hive_partitioning = true, union_by_name = true)');
      // Every table has the run columns, as ferment.track.connect gives them: prod's experiment is NULL.
      const have = new Set((await conn.query(`DESCRIBE _${name}`)).toArray().map((r) => r.toJSON().column_name));
      const missing = [['experiment', 'BIGINT'], ['arm', 'VARCHAR']].filter(([c]) => !have.has(c))
        .map(([c, t]) => `, NULL::${t} AS ${c}`).join('');
      await conn.query(`CREATE VIEW ${name} AS SELECT *${missing} FROM _${name}`);
    }
    return conn;
  })();
  return duck;
}
// A table's CSV: what it shows, as text.
document.querySelectorAll('button.csv').forEach((b) => b.addEventListener('click', () => {
  const t = b.parentElement.querySelector('table');
  const q = (v) => /[",\\n]/.test(v) ? `"${v.replace(/"/g, '""')}"` : v;
  const text = [...t.rows].map((r) => [...r.cells].map((c) => q(c.textContent)).join(',')).join('\\n');
  const a = Object.assign(document.createElement('a'), {download: b.dataset.file,
    href: URL.createObjectURL(new Blob([text], {type: 'text/csv'}))});
  a.click();
  URL.revokeObjectURL(a.href);
}));

function drawAll() { document.querySelectorAll('[data-chart]').forEach((el) => draw(el, CHARTS[+el.dataset.chart])); }
drawAll();
if (selected) select(selected);
// Redraw on a theme change (OS setting or a data-theme stamp): the colors are the mode's own steps.
matchMedia('(prefers-color-scheme: dark)').addEventListener('change', drawAll);
new MutationObserver(drawAll).observe(document.documentElement, {attributes: true, attributeFilter: ['data-theme']});
"""


EXPLORER_JS = r"""
for (const root of document.querySelectorAll('.explorer')) {
  const {items, sides} = JSON.parse(root.querySelector('.explorer-data').textContent);
  const side = {prod: sides[0], fermenter: sides[1]};
  const $ = s => root.querySelector(s);
  const esc = v => String(v).replace(/[&<>"]/g, c => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;'}[c]));
  const isField = v => v !== null && typeof v === 'object' && ('prod' in v || 'fermenter' in v);
  const keysOf = row => Object.keys(row).filter(k => k !== 'only_in' && !isField(row[k]));
  const catOf = (t, row) => {
    const ks = keysOf(row), kind = ks.length > 1 ? row[ks[1]] : '';
    const how = row.only_in ? 'only in ' + side[row.only_in] : 'differs';
    return [t, how, kind].filter(x => x !== '').join(' · ');
  };
  // category -> group -> rows
  const cats = new Map([['everything', new Map()]]);
  const byGroup = new Map(items.map(it => [it.group, it]));
  for (const it of items) for (const [t, rows] of Object.entries(it.diffs)) for (const row of rows) {
    for (const c of ['everything', catOf(t, row)]) {
      if (!cats.has(c)) cats.set(c, new Map());
      const g = cats.get(c); g.set(it.group, (g.get(it.group) || 0) + 1);
    }
  }
  const state = Object.fromEntries(new URLSearchParams(location.hash.slice(1)));
  let cat = cats.has(state.cat) ? state.cat : 'everything', group = byGroup.has(state.g) ? state.g : null;
  const save = () => {
    const p = new URLSearchParams({cat});
    if (group) p.set('g', group);
    history.replaceState(null, '', '#' + p);
  };
  const label = it => it.merchant || it.group;
  function renderCats() {
    const first = c => (c === 'everything' ? 0 : 1);
    const sorted = [...cats.entries()].sort((a, b) => first(a[0]) - first(b[0]) || b[1].size - a[1].size);
    $('.ex-cats').innerHTML = sorted.map(([c, g]) =>
      `<div class="ex-item${c === cat ? ' on' : ''}" data-cat="${esc(c)}">` +
      `<span>${esc(c)}</span><span class="n">${g.size}</span></div>`).join('');
  }
  function shown() {
    const f = $('.ex-filter').value.trim().toUpperCase();
    const hit = g => !f || g.includes(f) || (byGroup.get(g).merchant || '').includes(f);
    return [...cats.get(cat).entries()].filter(([g]) => hit(g))
      .sort((a, b) => b[1] - a[1]);
  }
  function renderGroups() {
    const list = shown();
    $('.ex-groups').innerHTML = list.length ? list.slice(0, 2000).map(([g, n]) =>
      `<div class="ex-item${g === group ? ' on' : ''}" data-g="${esc(g)}">` +
      `<span class="ex-mono">${esc(label(byGroup.get(g)))}</span><span class="n">${n}</span></div>`).join('')
      + (list.length > 2000 ? `<div class="ex-empty">${list.length - 2000} more: filter to find them</div>` : '')
      : '<div class="ex-empty">none</div>';
  }
  function cell(v) {
    if (v === null || v === undefined) return '<span class="none">none</span>';
    return esc(typeof v === 'object' ? JSON.stringify(v) : v);
  }
  function renderDetail() {
    const it = group && byGroup.get(group);
    $('.ex-title').innerHTML = it ? `<span class="ex-mono">${esc(label(it))}</span>` +
      (it.merchant ? `<span class="n ex-mono">&nbsp;${esc(it.group)}</span>` : '') : 'Select a merchant';
    if (!it) { $('.ex-detail').innerHTML = '<div class="ex-empty">Pick a category, then a merchant.</div>'; return; }
    $('.ex-detail').innerHTML = Object.entries(it.diffs).map(([t, rows]) => {
      const body = rows.map(row => {
        const ks = keysOf(row).slice(1), fs = Object.keys(row).filter(k => isField(row[k]));
        const key = ks.map(k => `<span class="ex-mono">${esc(row[k])}</span>`).join(' · ');
        const tag = row.only_in ? ` <span class="ex-tag ${row.only_in}">only in ${esc(side[row.only_in])}</span>` : '';
        const lines = fs.length ? fs.map((f, i) => {
          const a = row[f].prod, b = row[f].fermenter, d = !row.only_in && JSON.stringify(a) !== JSON.stringify(b);
          return `<tr>${i ? '<td></td>' : `<td rowspan="1">${key}${tag}</td>`}<td>${esc(f)}</td>` +
            `<td class="num${d ? ' diff' : ''}">${cell(a)}</td><td class="num${d ? ' diff' : ''}">${cell(b)}</td></tr>`;
        }).join('') : `<tr><td>${key}${tag}</td><td></td><td></td><td></td></tr>`;
        return lines;
      }).join('');
      return `<h3>${esc(t)} <span class="n">${rows.length}</span></h3><table><thead><tr><th>row</th><th>field</th>` +
        `<th class="num">${esc(side.prod)}</th><th class="num">${esc(side.fermenter)}</th></tr></thead>` +
        `<tbody>${body}</tbody></table>`;
    }).join('');
  }
  root.addEventListener('click', e => {
    const c = e.target.closest('[data-cat]'), g = e.target.closest('[data-g]');
    if (c) { cat = c.dataset.cat; renderCats(); renderGroups(); }
    if (g) { group = g.dataset.g; renderGroups(); renderDetail(); }
    if (c || g) save();
  });
  $('.ex-filter').addEventListener('input', renderGroups);
  $('.ex-copy').addEventListener('click', () => {
    const text = shown().map(([g]) => byGroup.get(g).merchant || g).join('\n');
    navigator.clipboard && navigator.clipboard.writeText(text);
    $('.ex-copy').textContent = 'copied'; setTimeout(() => { $('.ex-copy').textContent = 'copy'; }, 1200);
  });
  renderCats(); renderGroups(); renderDetail();
}
"""


def render(page: Page, footer: str = "") -> str:
    """The page as one HTML file."""
    charts: list[dict] = []
    body = "".join(_block(b, charts) for b in page.blocks)
    css = CSS.replace("LIGHT", _vars(0)).replace("DARK", _vars(1))
    sub = f'<p class="subtitle">{_inline(page.subtitle)}</p>' if page.subtitle else ""
    foot = f"<footer>{_inline(footer)}</footer>" if footer else ""
    data = json.dumps(charts).replace("<", "\\u003c")  # no tag in the data: nothing can close the script early
    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{html.escape(page.title)}</title>
<style>{css}</style>
<script src="{PLOTLY}" charset="utf-8"></script>
</head>
<body class="viz-root">
<main>
<h1>{_inline(page.title)}</h1>{sub}
{body}
{foot}
</main>
<script type="application/json" id="charts">{data}</script>
<script>{JS}</script>
{"<script>" + EXPLORER_JS + "</script>" if any(isinstance(b, Explorer) for b in page.blocks) else ""}
</body>
</html>
"""
