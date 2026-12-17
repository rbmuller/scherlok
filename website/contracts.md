# Draft data contracts

Run `scherlok contract orders` to print a proposed ODCS v3.2.0 contract from
the configured connection's stored profiles. Use `--output orders.json` to
write the draft to a file. JSON is valid YAML and requires no extra dependency.
The MCP `contract` tool returns the same document.

The command never queries the warehouse or enforces the contract. Review the
draft before committing it to your own repository. The identifier is stable
for the connection scope and table. Physical types are copied as recorded;
logical types are omitted because connector type mappings vary.

With fewer than five volume readings, only the schema is proposed. Otherwise,
rules use the latest 30 readings since the last approved baseline, using the
detectors' median and scaled MAD. Constant metrics use their observed value.
Monotonically increasing row counts receive a lower bound to accommodate
cumulative tables. A duplicate rule is proposed only when aligned readings
show a distinct count equal to the positive row count throughout. Each rule
records its history range. Insufficient or unusable metrics are omitted.
