# Test results

Last full run: **99 passed, 0 failed, 0 skipped in 71 s** (2026-12-11, Windows 11, Python 3.12, embedded Postgres 16 via `pgserver`).

```powershell
.\.venv\Scripts\python -m pytest -v -rA --junitxml=test-results.xml
```

The tests start real Postgres, gateway and stub-tool processes; the crash tests hard-kill the gateway. Feature numbers match the build spec. A row marked ×N is one test run with N inputs.

## Summary

| File | Feature | Tests | Passed | Time |
|---|---|---|---|---|
| `test_registry.py` | 1 Registry, 2 Permissions | 7 | 7 | 1.0 s |
| `test_rate_limit.py` | 2 Rate limit | 4 | 4 | 4.8 s |
| `test_idempotency.py` | 3 Idempotency | 5 | 5 | 2.7 s |
| `test_retries.py` | 4 Retries | 5 | 5 | 10.4 s |
| `test_crash.py` | 5 Crash safety | 4 | 4 | 18.2 s |
| `test_audit.py` | 6 Audit chain, 12 Audit at scale | 8 | 8 | 2.8 s |
| `test_concurrency.py` | 7 Concurrency cap and breaker | 7 | 7 | 17.0 s |
| `test_filters.py` | 8 Safety filters | 35 | 35 | 6.0 s |
| `test_pii_unit.py` | 8 PII masking edge cases | 15 | 15 | 0.0 s |
| `test_webhooks_approvals.py` | 9 Webhooks, 10 Approval | 7 | 7 | 5.5 s |
| `test_credentials.py` | 11 Credentials | 2 | 2 | 2.7 s |
| **Total** | | **99** | **99** | **71 s** |

## Registry and permissions (`test_registry.py`)

| Test | Scenario | Expected | Result |
|---|---|---|---|
| `test_health` | `GET /health` | 200 `ok`, with an `X-Request-Id` | Passed |
| `test_register_and_list` | Register a tool, then list tools | Tool appears in `/tools` | Passed |
| `test_register_rejects_bad_schema_and_unknown_filter` | Register with an invalid JSON Schema, then with an unknown filter | 400 `bad_tool` both times | Passed |
| `test_schema_violation_is_422_and_tool_not_called` | Call with a wrong type, then with a missing field | 422 `schema_validation` with field `$.message`; tool not called | Passed |
| `test_forbidden_tool_is_403` | Agent calls a tool it wasn't granted | 403 `forbidden`; tool not called | Passed |
| `test_unknown_tool_and_missing_agent` | Unknown tool; no `X-Agent-Id` header | 404; 400 `missing_x_agent_id` | Passed |
| `test_sync_call_succeeds` | Normal call to `echo` | 200 `succeeded`, 1 attempt, overhead header set | Passed |

## Rate limit (`test_rate_limit.py`)

| Test | Scenario | Expected | Result |
|---|---|---|---|
| `test_50_at_once_exactly_10_pass` | 50 concurrent calls, one agent and tool | Exactly 10 × 200 and 40 × 429 | Passed |
| `test_limit_is_per_agent_and_per_tool` | Another agent, or another tool, after one is exhausted | Has its own quota | Passed |
| `test_limit_survives_restart` | Use up the quota, restart the gateway | Still 429 | Passed |
| `test_window_slides` | Wait for old calls to leave the window | Calls allowed again | Passed |

## Idempotency (`test_idempotency.py`)

| Test | Scenario | Expected | Result |
|---|---|---|---|
| `test_duplicate_while_running_and_after` | Same key while the call runs, then after it finished | Same body each time; tool ran once | Passed |
| `test_many_concurrent_duplicates_run_once` | 10 duplicates at the same moment | Tool ran once | Passed |
| `test_same_key_different_input_is_409` | Same key, new input | 409 `idempotency_conflict` | Passed |
| `test_keys_are_scoped_per_agent` | Two agents use the same key | Two separate calls | Passed |
| `test_replay_does_not_use_rate_limit` | Replay a finished call many times | No 429 | Passed |

## Retries (`test_retries.py`)

| Test | Scenario | Expected | Result |
|---|---|---|---|
| `test_flaky_tool_every_call_ends_final` | Many calls to a randomly failing tool | Every call ends `succeeded` or `failed`, none stuck | Passed |
| `test_always_failing_gives_up_after_n_with_growing_backoff` | Tool always returns 5xx | 3 attempts with growing gaps, then 502 `tool_failed` | Passed |
| `test_4xx_is_not_retried` | Tool returns 4xx | 1 attempt, 422 `tool_rejected` | Passed |
| `test_timeout_fires_and_gateway_stays_responsive` | Tool hangs | Call times out; `/health` stays fast meanwhile | Passed |
| `test_connection_error_is_retried` | Tool URL points at a closed port | Retried, then fails cleanly | Passed |

## Crash safety (`test_crash.py`)

| Test | Scenario | Expected | Result |
|---|---|---|---|
| `test_crash_mid_sync_call_finishes_once` | Kill -9 the gateway mid-call, restart, resend the same key | Original result returned; tool executed once | Passed |
| `test_crash_does_not_leak_slot` | Kill -9 while a call holds a concurrency slot | Slot frees itself after its lease | Passed |
| `test_on_crash_fail_marks_outcome_unknown` | Crash during a call to an `on_crash: fail` tool | 502 `outcome_unknown`, no resend | Passed |
| `test_background_call_with_webhook_survives_crash` | Kill -9 during a background call with a webhook | Tool runs once; webhook arrives with the same delivery ID | Passed |

## Audit log (`test_audit.py`)

| Test | Scenario | Expected | Result |
|---|---|---|---|
| `test_chain_ok` | Verify an untouched log | `ok` | Passed |
| `test_edited_row_is_reported` | Edit one row directly in Postgres | Reported as `hash_mismatch` | Passed |
| `test_deleted_row_is_reported` | Delete a middle row | Reported as missing / broken link | Passed |
| `test_deleting_newest_three_is_reported` | Delete the last three rows | Reported as `head_mismatch` | Passed |
| `test_concurrent_writes_never_fork` | 30 audit writes at once | Contiguous `seq`, one chain | Passed |
| `test_paging_while_writing_skips_nothing` | Page through the log while calls are being written | No record skipped or repeated | Passed |
| `test_audit_filters` | Filter by agent, tool and time range | Only matching records | Passed |
| `test_incremental_verify_reads_only_new_rows` | Verify, add rows, verify incrementally | Only the new rows are re-hashed | Passed |

## Concurrency cap and circuit breaker (`test_concurrency.py`)

| Test | Scenario | Expected | Result |
|---|---|---|---|
| `test_cap_holds_with_20_slow_calls` | 20 slow calls, cap 5 | 5 × 200, 15 × 503 `tool_busy` with `Retry-After`; peak 5 at the tool | Passed |
| `test_background_calls_queue_behind_the_cap` | 20 background calls, cap 5 | All succeed; never more than 5 at the tool | Passed |
| `test_busy_call_frees_its_idempotency_key` | A call gets 503, then retries with the same key | Retry runs normally | Passed |
| `test_circuit_opens_then_recovers` | Tool keeps failing, then recovers | 503 `circuit_open` without calling the tool; closes after cooldown | Passed |
| `test_failed_probe_reopens` | The half-open probe fails | Circuit opens again | Passed |
| `test_overload_is_shed_with_503` | 8 calls with `MAX_INFLIGHT_CALLS=3` | 3 × 200, 5 × 503 `overloaded`; later calls work | Passed |
| `test_retries_respect_the_breaker` | Breaker opens partway through retries | Remaining attempts don't reach the tool | Passed |

## Safety filters (`test_filters.py`)

| Test | Scenario | Expected | Result |
|---|---|---|---|
| `test_url_guard_blocks_internal` ×16 | `localhost`, `127.0.0.1`, `10.x`, `192.168.x`, `172.16.x`, `169.254.169.254`, `[::1]`, `[::ffff:127.0.0.1]`, `0x7f.1`, `2130706433`, `0177.0.0.1`, `metadata.google.internal`, `evil.com@127.0.0.1`, `file://`, `gopher://`, `ftp://` | 400 `blocked_by_filter` (`url_guard`); tool not called; audited | Passed (16/16) |
| `test_url_guard_blocks_url_inside_text` | Metadata URL inside a sentence | 400 | Passed |
| `test_url_guard_allows_public_ip` | Public `https` URL | 200 | Passed |
| `test_filters_are_per_tool` | Tool registered with no filters | Not filtered | Passed |
| `test_injection_blocked` ×6 | `../../etc/passwd`, `' OR '1'='1`, `; rm -rf /`, `$(curl …)`, `UNION SELECT`, `..%2f..%2fsecret` | 400 (`injection`); tool not called | Passed (6/6) |
| `test_plain_text_passes_injection_check` | Ordinary text with punctuation | 200 | Passed |
| `test_pii_masked_in_response_and_audit` | Call the PII tool | Emails and phones masked in the response and the audit row | Passed |
| `test_audit_is_masked_even_without_pii_filter` | PII tool with `pii_mask` turned off | Audit row still masked | Passed |
| `test_injected_output_is_flagged_and_audited` | Tool returns "ignore previous instructions" | Flagged in `flags` and audited | Passed |
| `test_bad_output_is_blocked_and_audited` ×2 | Wrong-shape output; oversized output | 502 `unsafe_output`; audited | Passed (2/2) |
| `test_huge_body_rejected_fast` | 5 MB request body | 413 quickly | Passed |
| `test_deep_nesting_rejected` | Deeply nested JSON | 413 | Passed |
| `test_filter_crash_fails_closed` | A filter raises an exception | Call denied | Passed |
| `test_new_filter_is_a_small_change` | Register a new filter class | Works with one class plus one registry line | Passed |

## PII masking edge cases (`test_pii_unit.py`)

| Test | Scenario | Expected | Result |
|---|---|---|---|
| `test_phones_masked` ×6 | `+1-555-0100`, `(555) 010-0199`, `555.010.0142`, `+44 20 7946 0958`, `555-0100`, `+31 6 1234 5678` | `[PHONE]` | Passed (6/6) |
| `test_emails_masked` | `a.b+c@mail.example.co.uk` | `[EMAIL]` | Passed |
| `test_non_pii_untouched` ×8 | Timestamp, date, IP, UUID, order number, version, price range, large number | Unchanged | Passed (8/8) |

## Webhooks and approval (`test_webhooks_approvals.py`)

| Test | Scenario | Expected | Result |
|---|---|---|---|
| `test_signature_detects_one_changed_byte` | Change one byte of a signed body | Signature check fails | Passed |
| `test_async_call_webhook_and_poll` | Background call with a webhook URL | 202; poll shows the result; signed webhook received | Passed |
| `test_webhook_retried_until_acknowledged` | Receiver fails at first | Retried with the same delivery ID until 2xx | Passed |
| `test_internal_webhook_url_blocked` | Webhook URL points at an internal address | 400 `url_guard` | Passed |
| `test_approval_flow` | Destructive call; caller approves it, then another person does | Self-approval 403; then runs once; all steps audited | Passed |
| `test_approval_expires` | Nobody decides in time | 410 `expired`; late approve gives 409; tool not called | Passed |
| `test_rejection` | Approver rejects | 403 `rejected`; audited | Passed |

## Credentials (`test_credentials.py`)

| Test | Scenario | Expected | Result |
|---|---|---|---|
| `test_credential_never_leaks` | Search responses, the gateway log, the audit log and all call and webhook rows for the secret | Never found; stored encrypted; tool still receives it | Passed |
| `test_rotation_without_downtime` | Rotate the credential while calls are running | No call fails | Passed |
