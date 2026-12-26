# JoinBot release verification

Baseline is main at `ebefb2fca1f14a59547a5735c0be245561bdc5fb`. This report covers the correction commit containing it. Runtime, locked dependencies, original assets, polling transport, registry format, single Gunicorn worker and Render blueprint are unchanged. No production database was used for testing. The only new persistence consists of recovery metadata, deadlines, review archives and indexes. Rollback steps are in README.md.

## Results and boundaries

Local Linux CPython 3.15.3 and disposable MongoDB 6.0.26 passed 63 tests, including the original 47 with updated assertions for separate prompts. The CI workflow uses MongoDB 8.0. Check the commit's Python checks run for its result. Compileall, pip check and Ruff E4/E7/E9/F are separate local checks. Tests use fake Telegram responses. Live Telegram delivery, mobile layout, production MongoDB, Render rollout and real Internet bandwidth are NOT VERIFIED. No isolated Telegram bot, accounts or chats were supplied for this release. Approval still precedes private messaging. A successful approval can end temporary messaging permission.

The original dispatch waited for callback and input futures. A delayed response could stop polling. Review found additional paths that deleted unsaved input, combined panel text with instructions or erased reconciliation IDs. The corrections use durable per-update claims, ordered handlers, separate prompts and redacted review metadata. The final pass found two more issues. Queued commands now survive setup cancellation, and a recovered command send now activates its panel and completes cleanup. Old interrupted command receipts keep routing IDs on upgrade.

### Universal rules

VERIFIED means the named local check or source property passed. PARTIALLY VERIFIED identifies limits beyond those checks. Test names below omit the test_ prefix. Tests live in test_rules.py and test_production.py. UI functions are in bot.py.

| Rule | Status | Evidence and scope |
|---|---|---|
| 01 Panel formatting | VERIFIED | _start_panel_text, _settings_page_text and _open_setup. heading_width_and_format and prompt_separation_and_back |
| 02 Internal buttons | VERIFIED | _start_settings_keyboard, _settings_keyboard and Back rows. Source and callback payload checks |
| 03 Prompts | VERIFIED | send_text, _input_prompt and confirmed-save paths. save_failure_retains_inputs |
| 04 Root and child navigation | VERIFIED | _route, static_back_and_same_message |
| 05 Cleanup | PARTIALLY VERIFIED | _finish_command and _leave_page. Telegram may deny deletion |
| 06 Owner checks | VERIFIED | dispatch_batch, handle_admin_message and handle_callback_query. unauthorized, menu_revocation |
| 07 Idle traffic | PARTIALLY VERIFIED | _renew and poll_loop. Local socket measurements below |
| 08 Interactive panels | VERIFIED | _open_setup keeps instructions outside the keyboard message |
| 09 Text prompts | VERIFIED | prompt_separation_and_back, page_prompts |
| 10 Slash cleanup | PARTIALLY VERIFIED | owner_only_and_send_first, all_commands, recovered_settings_delivery_activates_panel. Live permissions unknown |
| 11 Page prompts | VERIFIED | _input_prompt, failed_prompt_replacement and replaced_join_prompt_remains_tracked |
| 12 Same message | VERIFIED | tg, static_back_and_same_message and replaced_settings |
| 13 External buttons | VERIFIED | external_markup_unchanged, external_style and coalesced_button_submission |
| 14 Fixed Back | VERIFIED | _route and prompt_separation_and_back cover direct and nested paths |
| 15 Performance | PARTIALLY VERIFIED | load and poll_continues_during_flood. No production latency guarantee |
| 16 Code quality | PARTIALLY VERIFIED | Shared helpers, lint and compile checks. No formal correctness proof |
| 17 Tests | PARTIALLY VERIFIED | Local integration and failure injection. Live matrix outstanding |
| 18 Cancellation | PARTIALLY VERIFIED | Broadcasts.cancel, cancel_preserves_queued_commands, broadcast_stops_before_actor_slot_available. In-flight Telegram calls can still finish |
| 19 Original content | VERIFIED | entity_spanning_two_placeholders, legacy, media and unchanged binary assets |
| 20 File reuse | VERIFIED | _default_send and asset_reuse with simulated invalid references |
| 21 Panel width | PARTIALLY VERIFIED | heading_width_and_format and setup body review. Client width varies |
| 22 Language | VERIFIED | Internal English strings inspected separately from user content |
| 23 Chat Picker | NOT APPLICABLE | No destination selection workflow |
| 24 Flood control | PARTIALLY VERIFIED | _once, delivery.retry, workers.Joins and Broadcasts. exact_wait, coordinated_deadlines, join_retry, restart_pin, receipt_replay_only_rejected_step. Unlabelled scope and ambiguous delivery remain limits |

### Command coverage

All eleven commands passed all_commands. The private owner boundary and send-before-cleanup behavior are tested separately. This is PARTIALLY VERIFIED end to end for each command. Tests do not cover every failure at every instruction.

| Command | Additional local evidence |
|---|---|
| /start | duplicate_start, asset_reuse, about_back, registry |
| /setstart | scoped_resets, concurrent_slots, stale_and_repeated, prompt_separation_and_back |
| /default | scoped_resets, unauthorized |
| /joinmessage | save_failure_retains_inputs, replaced_join_prompt_remains_tracked |
| /empty | scoped_resets and storage paths |
| /broadcast | broadcast_checkpoint_loss, race, uncertain |
| /pbroadcast | restart_pin, pending_pin_unknown, review_after_broadcast_cancel |
| /stats | stats_recovery, cancel_preserves_queued_commands |
| /cancel | pin_cancel_and_pages, cancel, poll_continues_during_flood |
| /commands | menu_scopes, unknown_action_review |
| /settings | static_back_and_same_message, recovered_settings_delivery_activates_panel |

### Recovery and traffic

The clock tests exercise 1, 10, 60, 300, 3,600 and 86,400 seconds. The polling regression injects a day-long refusal on a callback and on a setup input separately, then delivers a join and cancellation in the next poll. The shared cooldown test gates 20 copy attempts across eight workers, restores persisted deadlines and checks an explicit global signal. A refused step is retryable. An uncertain step requires review. Incomplete editor sessions are volatile. A restart can require resending an input or reopening the page. Cancellation of an active broadcast is persisted even with no available owner worker. An acknowledgement message can remain rate-limited.

No recurring network task was added or removed. The 25-second getUpdates request, MongoDB driver monitoring and 45-second renewal of a 90-second lease remain. Renewal costs one update per interval, about 1,920 per continuously running day. MongoDB bytes below include monitoring and renewal. Health checks use local state. New work includes startup recovery queries, per-update claims, mutation checkpoints, shared deadline writes on refusal and review archival. Retry timers wake for pending work. Setup now sends a separate instruction and deletes obsolete prompts, adding real API calls. The join-only workload does not measure that additional UI cost.

## Matched local measurements

Run both benchmark scripts outside each checkout with PYTHONPATH set to that checkout and JOINBOT_LOCAL_TEST=1. Use a fresh local mongod on port 27081 for each run. The network harness needs Linux and free loopback ports 20201–20203. The figures below use the final pair of runs. Scheduling and batch sizes vary. A single pair is insufficient to claim a sustained speedup.

### Socket measurements

bench_network.py counts actual bytes through TCP relays between the app, local MongoDB and a simulated HTTP Telegram endpoint. These exclude TLS, TCP/IP headers and Render ingress. Each pair is bytes transmitted / received. Startup spans imports through first successful poll. Idle covers 52 seconds with two outgoing polls and one lease renewal. Active covers 100 approvals, 100 text sends and one new poll. CPU, threads and RSS include the relay and HTTP server in the same Python process. MongoDB runs separately.

| Measurement | Reviewed | Corrected |
|---|---:|---:|
| Startup seconds | 0.6922 | 0.5841 |
| Idle RSS KiB | 52104 | 52380 |
| Peak RSS KiB | 56168 | 56384 |
| Threads idle / active sample | 17 / 72 | 17 / 73 |
| startup MongoDB | 5465 / 3280 | 8459 / 4186 |
| startup Telegram HTTP | 2287 / 542 | 2287 / 542 |
| idle MongoDB | 733 / 3190 | 733 / 3190 |
| idle Telegram HTTP | 628 / 268 | 628 / 268 |
| idle CPU seconds / one-core % | 0.1031 / 0.20% | 0.1739 / 0.33% |
| idle aggregate TX / RX bytes per second | 26.2 / 66.5 | 26.2 / 66.5 |
| active MongoDB | 141363 / 60878 | 140247 / 60652 |
| active Telegram HTTP | 54301 / 39011 | 54301 / 39011 |
| active CPU seconds / one-core % | 0.9841 / 93.90% | 1.0272 / 95.94% |
| active aggregate TX / RX bytes per second | 186702.3 / 95313.9 | 181701.7 / 93082.1 |
| Active elapsed seconds | 1.048 | 1.0707 |

### Processing and simulated API

bench.py replaces Telegram calls with a 2 ms approval delay and 1 ms text or photo delay. Latencies below are milliseconds from burst start to completion, in p50 / p95 / p99 order. MongoDB command counts use the driver listener. The workload includes queue time and local database time. A single join is a sample only. Broadcast wall time includes setup, checkpoints and completion notice with simulated copy and pin calls.

| Measurement | Reviewed | Corrected |
|---|---:|---:|
| 1 approval | 9.321 / 9.321 / 9.321 | 8.68 / 8.68 / 8.68 |
| 1 delivery | 23.77 / 23.77 / 23.77 | 18.089 / 18.089 / 18.089 |
| 10 approval | 15.02 / 17.662 / 17.662 | 22.64 / 25.54 / 25.54 |
| 10 delivery | 35.502 / 42.805 / 42.805 | 38.28 / 43.856 / 43.856 |
| 50 approval | 47.455 / 78.83 / 83.785 | 43.176 / 80.136 / 82.099 |
| 50 delivery | 103.885 / 126.563 / 126.996 | 104.213 / 129.06 / 133.125 |
| 100 approval | 65.11 / 108.961 / 115.299 | 77.662 / 141.615 / 147.209 |
| 100 delivery | 178.323 / 238.602 / 242.833 | 189.234 / 242.3 / 246.792 |
| 500 approval | 347.825 / 808.675 / 888.147 | 355.884 / 887.815 / 977.623 |
| 500 delivery | 723.67 / 1025.755 / 1053.042 | 769.56 / 1109.733 / 1137.219 |
| 1000 approval | 912.453 / 1842.42 / 1970.814 | 983.798 / 1870.669 / 2017.947 |
| 1000 delivery | 1215.131 / 2100.186 / 2156.042 | 1303.262 / 2136.705 / 2192.08 |
| 100 API / DB calls | 200 / 261 | 200 / 259 |
| 100 threads / peak pending approvals | 22 / 100 | 22 / 100 |
| 1000 API / DB calls | 2000 / 2156 | 2000 / 2159 |
| 1000 threads / peak pending approvals | 22 / 112 | 22 / 112 |
| normal API / DB calls | 101 / 309 | 101 / 309 |
| normal recipients per second | 375.0 | 347.1 |
| pin API / DB calls | 201 / 609 | 201 / 609 |
| pin recipients per second | 191.4 | 191.2 |
| Reload pending broadcast deadline ms | 0.55 | 0.58 |

### Interpretation

Idle byte counts matched. Startup added recovery and index work. The next long poll can cross the startup sample boundary. Batch writes and driver connection setup affect active bytes. Higher latency or memory and lower throughput in the corrected column are observed regressions for that run. The main demonstrated improvement is the poller's ability to accept new work during an editor wait. These simulations establish neither a Telegram sending quota nor a hosting capacity.

The last pair showed higher approval p95 at 100 joins (109 to 142 ms) and at 1,000 joins (1,842 to 1,871 ms). Normal broadcast throughput fell from 375 to 347 recipients/s. The earlier pair measured 340 and 338 recipients/s, respectively. These benchmarks replace the rate gate with a fake transport and use the same approval pool sizes, so they do not isolate a cost of the new gate. Idle CPU time in the final socket run rose from 0.103 to 0.174 seconds over 52 seconds and peak RSS grew by 216 KiB. Further production measurements would be needed to attribute the variance.

No numerical quality rating is assigned. Local tests establish specific properties. They do not demonstrate perfect reliability, exactly-once external delivery or maximum performance.
