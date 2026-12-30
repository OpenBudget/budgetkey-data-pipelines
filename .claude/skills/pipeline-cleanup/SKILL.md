---
name: pipeline-cleanup
description: Remove a budgetkey pipeline that nobody needs, or convert one from the dpp style (a list of "run:" steps in pipeline-spec.yaml) to a dataflows flow with tests, and prove that its output didn't change. Use when asked to delete, retire or clean up pipelines or processors, to go over the verdicts in the pipelines spreadsheet, or to convert, migrate or refactor a pipeline to dataflows.
---

# Removing and converting pipelines

The goal is fewer pipelines, all in one style, with logic that can be tested without running a pipeline. That's useful
now, and it's what a move to another framework needs. So **first remove, then convert**: don't convert what might go.

The verdicts are in the spreadsheet [BudgetKey pipelines: what to
keep](https://docs.google.com/spreadsheets/d/1_vtFO6y63ggxmrNDKsViB0Dwdhem13z8LqCLZp5Qt2Y/edit) (private to Adam), in
the column *Your verdict*. The column *Suggestion* is only ours: **no verdict means no decision**, so ask.

`pipeline_files.py`, next to this file, reads only public data and writes only to the folder you give it. Run it from
the repo's root, with its Python:

```bash
P="python -W ignore .claude/skills/pipeline-cleanup/pipeline_files.py"
$P info supports/supports-by-entity             # steps, dependencies, files with their dates, tables
$P fetch supports/supports-by-entity $DIR       # production's files, to $DIR/inputs and $DIR/production
$P run supports/supports-by-entity $DIR old --ref origin/master     # production's code, on a copy of $DIR/inputs
$P run supports/supports-by-entity $DIR new                         # your code (`git add` new files first)
$P compare $DIR/old/supports/supports-by-entity $DIR/new/supports/supports-by-entity
```

`$DIR` should be outside the repo. Production's files are at `https://next.obudget.org/datapackages/`, in the same tree
as `/var/datapackages` on the server. They can be large: the contracts are gigabytes.

## Removing a pipeline

1. **Check the verdict**, and that it still makes sense: `info` shows whether it still produces data.
2. **Look for readers** of each output: the pipeline's id, its files' path and its tables' names.
   - In this repo: `dependencies`, `load`, `load_resource`, `dependency://`, SQL in `.py` files, `*.source-spec.yaml`.
   - In the other repos of the organisation: the site, the API, the search, the chat's datasets.
   - A search only finds names. Read each match: `bank_of_israel` was also the name of a column.
   - What a search can't find: people who download the files, saved queries, other projects. Mention this.
3. **Open a PR** that removes the YAML entry, its code, tests and fixtures, and whatever only it used (shared
   processors, dependencies in `setup.py`, environment variables). Remove a pipeline together with those that depend on
   it. A missing dependency stops the others from running. One PR per area.
4. **The data stays** after the code is gone: files, tables, documents in the search index, and pages in the sitemaps.
   List them in the PR. **Ask before deleting any of it**, back up first whatever can't be downloaded again, and delete
   it only after the PR is deployed.

## Converting a pipeline

One pipeline at a time, and **don't change behaviour in the same PR**. If you find a bug, keep it, and open an issue.

1. `info` and `fetch`.
2. **Run the old code** and compare its output with production's. If they're the same, you have a trustworthy baseline.
   If not, find out why before you go on. Usually an input is newer than the output (`info` warns about it), or the
   pipeline reads a table, the network or the clock. The old code's local output is then the baseline.
3. **Convert**, in the layout below.
4. **Run the new code** with `run`, and not only by calling the flow from Python, which hides the first trap below.
5. `compare` old and new. It has to say `SAME`. Explain in the PR every field that you `--ignore`.
6. **Write tests** for the logic, with a few rows that you make up. Include missing values, and what's special in this
   pipeline. Don't copy personal details from the data into tests.
7. Compare the time that both runs print. See *Large pipelines*.
8. Open a PR that says what was compared: how many rows, and with which result. After it's merged, use the
   `pipeline-watch` skill, and then `fetch --outputs-only` and `compare` once more.

`run` has an empty database, and no secrets except those in your environment. For a pipeline that reads tables, scrapes,
or calls paid services, move that part to its own function and compare the rest, with the same rows given to both.
Check whether a pipeline sends anything out (emails, uploads, the search index) **before** you run it.

### Layout

The YAML keeps only what's about scheduling. The example is `supports/supports_by_entity.py`:

```yaml
supports-by-entity:
  dependencies:
    - pipeline: ./supports/with-entities
  pipeline:
    - flow: supports_by_entity
```

```python
def totals():               # The logic: no paths, no network, no database. This is what the tests run
    return DF.Flow(...)


def flow(*_):               # The connections, in one place
    return DF.Flow(
        DF.load(INPUT, resources='supports'),
        totals(),
        DF.update_package(name='supports-by-entity', title='Total supports, by entity id'),
        DF.dump_to_path(OUTPUT),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
```

- Logic on a single row or value belongs in a plain function, which a test can call without a flow.
- Pipelines that download should keep what they downloaded in one pipeline, and process it in another, so that a bug in
  the processing can be fixed without downloading again.
- Write paths in full, also instead of `dependency://`, as constants or in the call itself. `info` and `run` look for `/var/datapackages/` in the code.

### What replaces what

The standard dpp steps are thin wrappers of the dataflows functions (`datapackage_pipelines/lib/`), so most of the work
is mechanical. When in doubt, read the wrapper: what matters is the defaults.

| dpp step | dataflows |
| --- | --- |
| `add_metadata` | `DF.update_package(name=..., title=...)` |
| `load_resource`, `load_metadata` | `DF.load('.../datapackage.json', resources=...)` |
| `join`, with a target key of `null` | `DF.join_with_self(name, key, fields)` |
| `join` | `DF.join(source, key, target, key, fields, mode=..., source_delete=...)`. **Without `delete: true` in the step you need `source_delete=False`**: the defaults are opposite. `full: false` is `mode='inner'` |
| `filter` | `DF.filter_rows(lambda row: ...)`. A step with several values in `out` keeps every row that differs from **any** of them, which is usually all the rows |
| `sort`, `concatenate`, `unpivot`, `delete_fields` | `DF.sort_rows`, `DF.concatenate`, `DF.unpivot`, `DF.delete_fields` |
| `set_types` | `DF.set_type(name, type=...)` for each field |
| `rename_resource` | `DF.update_resource(old, name=new)`. Both keep the name of the file |
| `dump.to_path` | `DF.dump_to_path(out_path)` |
| `dump.to_sql` | `dump_to_sql_atomic`, in `common/`: `dump.to_sql` drops the table and only then fills it, and whoever reads it meanwhile fails |
| Our own processor | Move its logic to a function, and delete the processor when nobody else uses it |

### Traps

- **`dpp:streaming`**: without it on the last resource, the run fails with `Output pipe disappeared!`. Set it after
  `dump_to_path`, so that it isn't written to the output.
- **Only whole files prove anything**: `datapackage.json` is also written by runs that fail or have no data. `info`
  shows the dates of the data files.
- **The hash in `datapackage.json` changes** even when the files are identical, since each library calculates it
  differently. Use `compare`.
- **`compare` rounds numbers** to 6 digits (`--float-digits`), and reports a different order of rows without failing.
  Check whether the order matters to the readers, for instance when they keep the first row of each key.
- **The order of a crontab here** is celery's: minute, hour, day of week, day of month, month.
- **A changed pipeline runs again** after the deploy, and so does everything that depends on it. A push to master also
  stops whatever is running. Check the status page before you merge, and collect a few conversions into one merge.

### Large pipelines

Each dpp step is a process of its own, and they work in parallel. A flow is a single process, so a long pipeline with
heavy steps can become slower. Compare the times on the full input, and not on a sample. If it's much slower, split it
into two pipelines where the data is worth keeping anyway, or do the heavy part in SQL.
