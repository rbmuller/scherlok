# dbt test audit

Critical tests can exist in a project and still never run in production.
For example, a production job selecting `tag:standard` may omit error-severity
tests tagged `critical`. Audit the selectors used by each production job to
find those gaps before relying on the test suite.

```bash
scherlok dbt-audit --project-dir . --select "tag:standard" \
  --select "path:models/marts" --profiles-dir ~/.dbt --target prod \
  --fail-on error --output json
```

Generate a current manifest with `dbt compile` first. Each selector is resolved
by a separate `dbt ls` invocation, and the results are combined. Pass the
production profile directory and target when they differ from dbt's defaults.
The report lists unselected tests with severity and tags, and models without
selected direct tests, prioritizing models upstream of exposures.

The root project is audited by default. Use `--include-packages` to include
tests and models from installed packages. Without `--fail-on`, the report
does not fail the command. Use `--fail-on error` to exit 1 for an unselected
error-severity test, or `--fail-on warn` to exit 1 for any unselected test.
Use `--output json` for automation.

The audit does not apply `--exclude`. Pass the selection the production job
actually runs after exclusions, or excluded tests may appear selected.

The audit reads manifest metadata and selection results. dbt uses the profile
to parse the project. The audit cannot determine whether tests run before or
after publication, since orchestration order is outside the manifest.
