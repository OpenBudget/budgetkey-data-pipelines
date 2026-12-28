# Government contracts

Each government office publishes a report on its contracts every quarter, as a workbook on gov.il. The pipelines here
collect the reports, load the orders in them, and keep the last known details of each order in `contract_spending`.

| Pipeline | What it does |
| --- | --- |
| `quarterly-contract-spending-report-uris` | Lists the reports on gov.il, with the year and quarter of each one (`report_period.py`) |
| `quarterly-contract-spending-reports` | Archives the files and loads all of them (`load_reports.py`) |
| `quarterly-contract-spending-reports-check` | Fails when many of the recent reports have no paid amounts. Nothing depends on it |
| `quarterly-contract-spending-reports-quality` | Tests each report, and lists the ones that someone has to check (`report_quality.py`). Nothing depends on it |
| `quarterly-contract-spending-reports-data` | Connects the orders to tenders, and sorts them by period |
| `latest-contract-spending` | One row for each order, budget code and office, with all its payments |

Every run reads all the reports again and replaces the table at once, so there is never anything to reload by hand.

## Where the reports come from

Everything is loaded from the `budgetkey-files` bucket, never directly from gov.il (`report_archive.py`):

- `spending-reports/files/`: the files. Each one is downloaded once, and is named by its URL alone.
- `spending-reports/rows/`: a gzipped CSV for each report that we have no file of. These are reports from foi.gov.il,
  which is gone, and reports that were removed from gov.il. When a file turns up, it's used instead of the CSV.
- `spending-reports/originals/`: the files as they were published, for the ones that we corrected.

Rows that are in the DB and have neither a file nor a CSV are added to `rows/` before the table is replaced. The DB is
never the only place that has them.

## What happened with a report

`quarterly_contract_spending_reports_errors` has a row for every report, also the good ones: why it wasn't loaded, how
many orders it has and how many have a paid amount, how many rows were dropped and why, and which headers are unknown.
`left-out` is why a report isn't loaded on purpose.

```sql
select "report-title", "load-error", "unknown-headers", "missing-columns", "bad-rows-reasons", "report-file"
from quarterly_contract_spending_reports_errors
where "report-date" > '2026-01-01' and coalesce("report-executed-rows", 0) = 0
```

**A new template.** Add its headers to `report_columns.py`, which is the only place that has them, and bump the revision
of `quarterly-contract-spending-reports` in `pipeline-spec.yaml`. Add the template to `test_report_workbook.py`.
Headers that we don't want are listed there too, so that whatever is unknown is really new.

**A faulty file** (no header row, a header that was erased). Make a corrected copy and replace the archived one. The
original is kept, and a file that can't be loaded is refused:

    python report_archive.py <report url> <corrected file>

## Which reports are wrong

`quarterly_contract_spending_reports_quality` has the reports that failed a quality test: nothing was paid, the amounts
are not the ones of the previous report, the dates or the suppliers are not the ones that most reports have for the same
orders, the same file for two quarters, and so on. `needs-review` has the tests that
nobody has checked yet:

```sql
select "report-publisher", "report-year", "report-period", "failed-tests", "report-url"
from quarterly_contract_spending_reports_quality where "needs-review" is not null
```

What we found in each check is in `report_reviews.csv`. A report can be `correct` as it is (sometimes with the period
that its title got wrong), or left out: `not-contracts`, `bad-copy` or `unusable`. A review is about the content of the
file, so it's void when the file is replaced. `.claude/skills/contract-report-review` explains how to check a report and
how to correct it, and has a tool for it.

## Reading the amounts

- `volume` is the value of the order and `executed` is what was paid for it so far, from its start. The reports also
  have the amount paid during the period: never map it to `executed`.
- `executed` is empty when a report doesn't say how much was paid. It's not zero. In `contract_spending` the last
  known amount is used, or zero when there's none.
- The amounts in a report cover only the lines of the order that are still open. Lines that were paid in full are
  closed, usually at the end of the year, and their value and payments are gone from the next reports. In
  `contract_spending` they are kept: `accumulate_payments.py` adds the amounts that disappeared to the ones that came
  later, in `executed`, in `volume` and in `payments`. The amounts of `quarterly_contract_spending_reports` are the
  ones that the office reported.
- When the paid amount falls and the value doesn't change, it's taken as a correction. So is an amount that jumps in
  one report and returns to what it was in the next.
- Hospitals have their own accounting system. Their reports have only orders of the last quarter or two, so what was
  paid for an order later is not published.
- A sheet that repeats an order has parts of it, and they add up. A file with several sheets usually has one for each
  quarter, so they don't add up and the largest amount is used.
- Orders without a budget code are dropped, and counted. These are mostly from a few hospitals.
- Some columns mix company numbers with ID numbers of private people. Only company numbers are taken from them.
