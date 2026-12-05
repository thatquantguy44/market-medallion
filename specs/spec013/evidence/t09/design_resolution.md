# OTC-T09 initial design review resolution

Both initial fresh read-only EGM personas returned assessments before implementation.
CD-T09-001 (Major) and IR-T09-003 (Nit) identified the literal no-socket/PG
contradiction: fixed by limiting the prohibition to provider access and pure/
SQLite paths, permitting only the selected PostgreSQL storage connection.
IR-T09-001 (Major) requested exact wire fields/order/status/null semantics:
fixed in t09_design.md's wire schema with complete/missing examples.
IR-T09-002 (Major) requested explicit pure-boundary validation and trust rules:
fixed with scope/count/token/identity/membership validation and a documented
warehouse seal boundary. A fresh design pass will read the corrected contract
before production implementation. No full upstream convergence is claimed.

The corrected design pass found CD2-T09-001 (Blocker): Gold calls inspect,
which validates the selected snapshot and referenced version seals but not all
unselected history. Narrowed the assurance accordingly; full chain/inventory
checks remain the separate history API. The second readiness pass found no
findings. These bounded read-only reviews are design input, not a claim of a
full upstream interactive review loop. Final implementation review is separate.

Final implementation pass CD3-T09-001 (Major) found contradictory latest-attempt
metadata could survive the pure boundary. Reproduced with nine failing cases,
then added explicit scope/origin/status, canonical clock, sequence and selected
publication-context consistency checks. Publication metadata stays read-only;
valid failed/PENDING refreshes retain prior membership. Eleven focused cases
cover this correction. Re-review the final changed inputs before acceptance.

Native returns above are retained as JSON values without normalizing their status
or paths. The revised design returns used `complete` / `pass`; those malformed
statuses are historical input only and are not accepted verifier records. The
final record binds fresh completed reviewers to the final exact input bytes.
Prior findings and fix decisions stay here rather than disappearing from the
history. No full upstream convergence or filesystem/host isolation is claimed.

Fresh compatibility re-review CD4-T09-001 (Blocker) and IR4-T09-001 (Major)
identified two legitimate preserved statuses missing from the new whitelist:
OUT_OF_ORDER and REPLACEMENT_DEFERRED. Three real-reader cases failed before the
fix (migrated deferred cutoff and out-of-order cutoff with/without a prior
publication). Added those existing nonpublished states, retaining strict
scope/clocks/order and no-false-success checks, and documented their meaning.
Fresh review must bind the final changed inputs. All fixes are within the
user-authorized offline OTC-T09 scope; no source or runtime authority is inferred.

Final fresh native returns from `/root/otc_t09_final_bound_codebase` and
`/root/otc_t09_final_bound_readiness` both report completed with no findings.
They read the final source/design bytes (including the explicit final whitelist
edit); the final record binds 21 inputs. Earlier Blocker/Major findings above
are fixed within the authorized offline scope; no unresolved decisions remain.
The upstream full-loop workflow and host isolation were not claimed or tested.
