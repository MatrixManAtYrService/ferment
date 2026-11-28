# Pages

When a run succeeds, the runner renders its report as one self-contained
HTML file, `page.html` beside `report.json`. It can be published as is
(GitHub Pages serves a repo's `docs/` folder) and linked to.

## The default page

A structured experiment gets a page without asking. It shows what varied
between the arms, each prediction with its verdict, the first divergence,
and the deltas there. For "does the rewrite match", that's usually all you
need.

## Your own page

Pass a function from the report to a `Page`:

```python
from ferment.lab.page import Chart, Charts, Fact, Facts, Page, Series, Table, Text

def page(report: dict) -> Page:
    j = {x["prediction"]: x for x in report["judgements"]}
    return Page(title="Rewrite vs reference", blocks=[
        Text("Every case of the corpus, sent to both stacks; answers compared after canonicalizing."),
        Facts([Fact(str(len(report["arms"])), "arms"), Fact(report["verdict"], "verdict")]),
        Charts("Per-request time", [Chart("by case", x_title="case", y_title="ms",
               series=[Series("reference", xs, ref_ms, slot=1), Series("candidate", xs, cand_ms, slot=2)])]),
        Table(["case", "reference", "candidate"], rows, heading="Cases that differ"),
    ])

@structure.experiment(page=page)
def rewrite_matches() -> RewriteMatches: ...
```

A page reads **only the report**, so whatever it shows has to be in the
report. A one-arm `Predicate` keeps its lens's entries in its judgement, and
a `Trend` keeps its points. For anything else, add a `Predicate` whose
readings you want on the page.

## Blocks

| Block | Shows |
|---|---|
| `Text(text, heading=)` | prose |
| `Facts([Fact(value, label)])` | headline numbers as tiles |
| `Charts(heading, [Chart(...)])` | line, scatter or bar charts. `Series(slot=)` fixes an arm's colour across every chart |
| `Table(columns, rows, numeric=, csv=)` | every number, downloadable |
| `Gantt(title, [Bar(...)])` | spans on lanes: when each request or task ran |
| `Explorer(items, sides=)` | a two-pane browser over per-case differences |
| `Data(files)` | Parquet files the page queries in the browser with DuckDB-Wasm (`ferment.lab.tables`) |

The look follows a fixed method rather than taste: one y axis per chart,
fixed colour slots per series, hover on every mark, a table of every number,
and validated light and dark themes.

## A page in markdown

`markdown(text, values=, slots=)` builds a page from markdown. `{name}` and
`{name:,}` put a report value in, and a line holding `{{name}}` puts a chart
or table there. A name the page doesn't provide is an error, so a typo can't
reach the page.

## Rendering again

`POST /experiments/{id}/page` re-renders a finished run's page with newer
page code (and optionally a newer script), without running anything again.
The run's markdown, `<script>.md` beside the script, travels with it, and a
markdown page can read it.
