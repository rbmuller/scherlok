
### Audit production test selection

`scherlok dbt-audit --project-dir . --select "tag:standard" --select "path:models/marts"`

Generate a current manifest with `dbt compile` first. Each selector is resolved
by a separate `dbt ls` invocation, and the results are combined. The report
lists unselected tests with severity and tags, and models without selected
direct tests, prioritizing models upstream of exposures.

Use `--output json` for automation and `--fail-on` to exit with status 1
when an error-severity test is unselected. The audit reads manifest metadata
and selection results. It does not query the warehouse or access the profile
store. It cannot determine whether tests run before or after publication,
since orchestration order is outside the manifest.
