# Initial bounded design findings

Actual reviewers: `/root/t20_design_codebase` and `/root/t20_design_readiness`.
Their initial returns are preserved alongside this log. No implementation began
before these findings were resolved and the amended design received fresh review.

- T20-CB01 / IR-T20-02: amended design requires coordinated existing-only,
  nonblocking acquire/writer/ingest locks and journal/unresolved/source guards.
- T20-CB02 / IR-T20-04: immutable retirement receipts bind per-table canonical
  frozen-row counts/digests; health streams zero-or-exact residual validation.
- T20-CB03: existing-only writable catalog mode skips initialization and refuses
  missing native identity/markers without repair.
- IR-T20-01: archive fsync/exclusive install/parent fsync precedes durable receipt;
  orphan archives are reused only after full typed frozen-projection verification.
- IR-T20-03: saved plans compare immutable identity/head/policy/candidate fields;
  progress is separate so original plans resume multi-candidate partial success.

All fixes are within the user's authorized capacity/older-snapshot cleanup scope.
Fresh re-review is required; this log alone is not acceptance or a clean review.

- T20-CD-001 / T20-IR-01 (second fresh round): design now explicitly requires
  safe retired-directory creation, its fsync and parquet-parent fsync before
  receipt commit/destructive cleanup, with first-retirement order assertions.

## Initial final-implementation review

Actual reviewers `/root/t20_final_codebase` and `/root/t20_final_readiness` returned
four Majors, preserved in implementation_initial_* returns.
- T20-FINAL-CD-01: canonical receipt installation now stages outside retired/;
  real os._exit subprocess tests leave held stages without poisoning inventory.
- T20-FINAL-IR-01: every destructive continuation re-fsyncs archive/receipt files
  and directory edges, including retry after failed parent fsync or visible link.
- T20-FINAL-CD-02 / T20-FINAL-IR-02: retention entrypoints and receipt checks
  normalize safe absolute roots; overlap checks also honor filesystem identity.
  Relative child/same/ancestor refusal tests and a case-alias test cover this.
All fixes remain within authorized scope; fresh final re-review is required.

## Second final-implementation review

Actual `/root/t20_final_fixed_codebase` and `/root/t20_final_fixed_readiness`
returns are preserved in implementation_second_* files.
- That round's T20-FINAL-IR-01: snapshot-parent fsync now runs even when retry
  observes an already absent directory; publication re-syncs the parent before
  source collection. SQLite/native failed-rmdir-sync tests cover retry and publish.
- T20-FINAL-CODEBASE-01: immutable caller row/byte counters are now checked before
  any archive restoration; archived-read tests use a valid retained history and tiny caller limits to
  prove refusal before the extraction helper is entered.
Fixes are within authorized scope; fresh re-review follows.

## Third final-implementation review

Actual /root/t20_final_recovery_codebase and /root/t20_final_recovery_readiness
returns are preserved in implementation_third_* files. T20-CD-001 and
T20-RECOVERY-READINESS-001 identify the same last-unlink crash boundary.
Health, publication and different-plan skips now require the generation directory
to be absent; an empty directory remains pending. Only the original plan removes
it and syncs the snapshots parent. The new SQLite/native test first failed twice,
then exercises health pending, publication refusal, another-plan refusal and
original-plan retry through rmdir/fsync. This fix is within authorized scope;
fresh exact-byte re-review follows.

Final fresh reviewers /root/t20_empty_directory_codebase and /root/t20_empty_directory_readiness completed all required reads and returned no findings. Their actual JSON returns and current exact-byte review.json are preserved. Prior design_review.json is historical phase evidence; final review.json binds the implemented design and source bytes.
