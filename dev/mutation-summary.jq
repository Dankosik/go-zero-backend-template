def findings:
  [.files[]?.mutations[]?
   | select(.status != "KILLED" and .status != "SKIPPED")
   | "\(.status)  \(.id)" | @html] | sort;

"### Mutation review · \(input_filename | split("/") | last)",
"",
"| Matched files | Killed | Lived | Uncovered | Timed out | Not viable | Errored | Flaky |",
"| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
"| \(.verdict.matched_files) | \(.mutants_killed) | \(.mutants_lived) | \(.mutants_not_covered) | \(.mutants_timed_out + .mutants_run_timed_out) | \(.mutants_not_viable) | \(.mutants_errored) | \(.mutants_flaky) |",
"",
(if .mutants_killed + .mutants_lived == 0 then "**No mutation received a test verdict.**" else empty end),
(if .test_map and .test_map.mapped < .test_map.tests then "Incomplete test map. See the run log for package fallbacks." else empty end),
(findings as $items |
 if ($items | length) > 0 then
    "Replay survivors at the owning boundary with `just mutate-one '<ID>' cross`. Full results are in the JSON artifact.",
    "<pre>", ($items[:40][]), "</pre>"
 else empty end),
""
