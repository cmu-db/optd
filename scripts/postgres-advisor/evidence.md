# Export reviewed PostgreSQL evidence offline

`export_evidence.py` reads one private, normalized JSON envelope. It does not contact
PostgreSQL, replan SQL, or verify a private archive. A separate verifier must check the
original run and provide the SHA-256 of the exact envelope bytes through a trusted channel.
Do not use a digest computed from an unreviewed envelope as approval.

```sh
python3 -B scripts/postgres-advisor/export_evidence.py "$envelope" --sha256 "$approved_sha256"
```

The command writes one v1 JSON object to stdout on success. Keep inputs outside Git.
Review the output before sharing it. Never distribute raw reports, plans, or notices.

## Private input contract

The verifier must bind the case, scale, planner binary, catalog, advice, executed SQL wrappers,
result checks, and per-slot plans and diagnostics to one completed run. Reject smoke tests,
aborted runs, mixed attempts, stale checksums, and unverified hint use. Check the JOB freeze,
journal, seal, and file receipts or the matching Q3 pack and partial timing receipts before
normalizing. Do not substitute the current advisor, a new export, or a different scale.

`test_export_evidence.fixture(True)` and `fixture(False)` build synthetic JOB and Q3 examples.
The input keys are:

- `version: 1`, `batch_status: "complete"`, `source_manifest_sha256` for the private receipt,
  `pack_id`, `case_id`, `pg_version: "19.0"`, `planner_kind`, `planner_sha256`, `catalog_sha256`,
  and `sql_sha256`. Hash original bytes, not JSON reserialization. The SQL digest covers the
  original UTF-8 query, not its hint comment or execution wrapper. The exporter accepts the
  canonical SLT query with or without a final LF and checks the exact supplied bytes.
- `noise` is the recorded `noisy` or `quiet` flag. Omission means `unknown`.
- `protocol` specifies `control_slot`, `warmup_namespace`, `warmup_slots`, `measurement_slots`,
  and `minimum_matched`. The output preserves these fields in `provenance.protocol`.
  JOB uses `shared` with disjoint IDs for control 0, warmup 1, and measurements 2 through 4.
  Q3 uses `separate` with `null` control, warmups 1 and 2, and measurements 1 through 6.
  IDs must be unique within each namespace. Only measurements enter `report.rounds` and medians.
  All three JOB pairs or all six Q3 pairs must match for the exporter to report a median.
- `advice` contains `original_sql`, `hinted_sql`, `catalog_version`, ordered `hints`, and
  `physical` with `status: "selected"` and `scope`. For `job-imdb/11c`, use the `benchmark`
  full winner and bare catalog digest. For `tpch-sf0.1/q3` or `tpch-sf1/q3`, use the `advisor`
  join-subtree upload with its `upload-` prefix and final serial `Set` hint.
- `report.arms` maps `native` to `[]` and `fixed` to the original hint list. `report.skipped`
  is `{"leading":"not_run"}`. `report.parity` is `result_check` for JOB or `typed_receipt`
  for Q3. Set `typed_receipt` only after verifying a typed receipt for each of the six Q3 rounds.
  The exporter checks this attestation, not raw per-trial rows.
- `report.rounds` contains one object per measurement slot in order. Each has `slot`, `native`,
  and `fixed`. Each successful arm has `status: "ok"`, raw `diagnostics`, and `explain` with the
  original single-element PostgreSQL JSON array. An absent arm or a recognized failure excludes
  the pair. Do not invent notices or plans for incomplete captures.

## Output semantics

`provenance.source_sha256` pins the entire envelope, including its receipt digest. Only matched
slots count. Each measured arm reports the unrounded median of `[0].Execution Time` in milliseconds,
its trials, and the first matched slot's PostgreSQL plan. `actual_rows` is per loop. Plan IDs
are local to that arm. No node timing, query text, predicates, or diagnostics are copied.
Only `fixed` carries the checked original hint comment. A Q3 fixed arm includes a serial hint;
its native arm is not a serial control. A missing arm has zero matched rounds, empty trials,
and null timing, sample, plan, and hint fields. `selected.plan_dag` is always null. A PostgreSQL
plan is not evidence of the optimizer's selected cost estimates.
