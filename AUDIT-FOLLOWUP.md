# Koma reliability audit and follow-up

December 13, 2026 · Base `0fd31a6` (v0.3.0) · Branch `fix/audit-reliability`

## Conversation

The initial request was a read-only Ponytail audit of the whole repository. It covered the six Rust crates, deployment configuration and tests, assuming a self-hosted installation with several readers, 300–900 manga and 75,000–230,000 chapters. The audit found 18 issues. Temporary checks reproduced 11. The original workspace passed 849 tests with three ignored.

The follow-up request was “fix all and note this conversation to md and work in different branch”. The fixes were developed on `fix/audit-reliability`. The original recordings and the user's data were left untouched.

## Findings and changes

| # | Audit evidence | Change |
|---|---|---|
| 1 | A malformed manga memo left the title missing but the restore job said success. | A nonempty list of title errors fails the job. Sync checks that status before advancing. Successfully imported titles remain in place. |
| 2 | Both settings sections disappeared when exporting the full fixture. | Manual and scheduled exports use the effective inclusion flags, the current reader's preferences and permitted server settings. The legacy library-only byte comparison explicitly excludes both sections. |
| 3 | No task created the daily backups promised by the defaults. | The background scheduler checks local time, writes one file per account, records the completed date and applies retention after a successful run. |
| 4 | A failed configuration read turned a 5,089-byte file into 27 bytes. | A read error stops the change. The editor validates the whole batch and replaces the file through a temporary file in the same directory. |
| 5 | A crash during H2 export could leave an empty destination that blocked retry. | New databases are built beside the destination and published only after a successful database checkpoint and shutdown. A pre-existing database still goes through the existing safety checks. |
| 6 | An unloadable WASM update removed the working package. | Stage and load the candidate separately. Publish only after loading and checking its package identity. |
| 7 | Saving to a directory returned success. | The disk writer returns the actual result to queue operations. A repeated request can retry the save. |
| 8 | A rejected batch with an invalid server setting changed a reader preference. | Validate both sets of values before applying them. Roll back reader changes when saving or resetting the configuration fails. |
| 9 | GraphQL returned CBZ enabled while the worker still reported disabled. | Apply format, concurrency and update interval changes to running workers, including resets and restores. |
| 10 | Restart turned the saved order [102, 101] into [101, 102]. | Restore the saved order while retaining normal sorting for new requests. |
| 11 | A second invalid move left the first move hidden until another enqueue. | Validate the whole batch before moving any item. |
| 12 | Eight-hour sessions never reached the default twelve-hour update interval. | Store manual and automatic update times in the settings directory so the next session can catch up. |
| 13 | Production supplied no new-chapter callback. | Enqueue for opted-in readers using their library membership, unread exclusion, reupload and chapter limit preferences. |
| 14 | A failed tracker save and retry showed POINT_100 in memory but POINT_10 after restart. | Save a candidate copy before publishing tracker preferences. Log failures and allow a retry. |
| 15 | Reset retained an extra extension preference until restart. | Replace the entire configuration snapshot with the defaults. |
| 16 | A one-image archive reported 100 bytes on HEAD and 212 on GET. | Reuse the archive size calculation that includes ZIP headers. |
| 17 | WebP pages stayed WebP under a JPEG conversion rule. | Apply the matching MIME rule or default rule before packaging. Convert local images with the existing image library or send the image to an explicitly configured conversion URL. |
| 18 | One changed title caused every chapter for the reader to be loaded. | Restrict chapter, metadata, category and tracker reads to batches of at most 500 selected manga IDs. |

## Operating details

- Scheduled backups use the server's local calendar. The first check after the configured time can catch up for the day. Zero interval disables creation. Zero retention disables removal. The completion date lives in `.last-backup` under the configured backup directory.
- Treat exported backups as private. They can include the reader’s SyncYomi API key, conversion headers and server settings. Server login credentials, database credentials and proxy credentials are excluded. A restored sync configuration remains disabled until the reader enables it.
- New conversion rules affect downloads being packaged. Existing finished chapters are left alone. A configured HTTP converter receives the original image bytes as a POST body. JPEG uses the configured quality. Other native formats use their encoder defaults.
- A failed queue save reports the error. The running queue can already reflect the requested change. Retry the operation after restoring write access.
- The audit did not benchmark the changed code with 230,000 chapters or exercise external providers. The automated checks use local fixtures and isolated data roots.

## Verification

The original commit and the branch both passed 543 of 554 HTTP cases. Each ran in its own temporary data directory using copies of the original cases and a scratch launch script. Both debug runs used a larger worker stack because the original debug executable overflowed its default stack.

The replay summaries matched exactly after excluding the report paths. The six About differences were c018, c020, c042, c247, c250 and c251. The five login HTML differences were c239, c240, c241, trap-240 and trap-241. The running branch also wrote an automatic backup for account 1 and its completion marker.

The local SyncYomi end-to-end test passed with two instances of the modified server and 500 synthetic titles. The test included restarts, conflicting edits and chapter progress. Both servers used disposable data roots.

The full backup fixture includes a chapter with a NaN chapter number. Its recorded database snapshot already reports a failed insert. The full restore test now expects a failed job and verifies that valid settings survive. The separate test for excluding server settings runs without importing the malformed manga. No recording or database snapshot changed.

The AST scan exited successfully on both trees. Both emitted 75 warnings with the same counts per rule. The Rust Anything gate returned `not_bridged` for `core`, `config` and `track` because the repository lacks their bridge manifests. No gate was waived.

## Final local checks

Formatting and whitespace checks passed. Both Clippy runs passed with warnings treated as errors. The workspace passed 862 tests, up from 849 on the original commit. Three tests requiring external extension packages or live stores remained ignored. Optional live backup and JVM shadow comparisons had no input configured.

After reviewing the verification results, the user requested “merge to main and push”. Commit `6cb27ef` was merged into `main` with the missing bridge manifests and 11 baseline replay differences still outstanding. The existing About and login responses were left alone.

```text
$ cargo fmt --all -- --check
$ cargo clippy --workspace --all-targets -- -D warnings
    Finished `dev` profile [unoptimized + debuginfo] target(s) in 1m 56s
$ cargo clippy --all-targets -- -D warnings
    Finished `dev` profile [unoptimized + debuginfo] target(s) in 0.81s
$ cargo test --workspace
test result: ok. 17 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.02s
test result: ok. 733 passed; 0 failed; 2 ignored; 0 measured; 0 filtered out; finished in 30.99s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 53 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.14s
test result: ok. 0 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 53 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
```
