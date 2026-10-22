# Capacity simulation: Local machine (not Render)

- **When:** 2026-10-22T18:38:52.163Z
- **Load:** 30 min of a busy hour for 10 workspaces x 5 campaigns; then 2.6 min for the backlog to clear.
- **Jobs:** 211 added, 211 completed, 0 failed, 0 left.
- **Providers:** stubbed; no real calls were made.

> **Read this first.** This run was on a developer laptop, not Render. Memory figures carry over (it is the same backend build), but Render free has far less CPU, so response times and waits there will be worse. While it ran, the real scheduled tasks also fired and failed fast against a fake database key, adding a little sweep load. Rerun against the deployed services (see the README, "Capacity simulation") before relying on the timings.
>
> A 2-minute run sped up x10 showed free tasks waiting up to 88 s behind money tasks; at real speed the longest wait was 17.5 s, so that was an effect of the speed-up (scout-jobs polls every 2 s regardless of speed).

## Results

| Measure | Result |
|---|---|
| Backend peak memory (RSS) | **230 MB** of 512 MB on Render free (heap 128 MB) |
| API response time while jobs run (`/api/health`, 1931 samples) | p50 4 ms, **p95 5 ms**, max 24 ms |
| Backend event-loop delay | worst p99 31.6 ms, worst single 55.9 ms |
| Jobs per minute (completed) | **6.5** |
| Longest queue wait | **17.5 s** (money tasks: 16.7 s) |
| Most jobs running at once on the backend | 3 (limit 3) |

| Task | Added | Completed | Failed | Per min | p95 wait (s) | Max wait (s) |
|---|---|---|---|---|---|---|
| draft | 38 | 38 | 0 | 1.2 | 2 | 4.8 |
| enrich | 5 | 5 | 0 | 0.2 | 13.5 | 16.7 |
| find | 5 | 5 | 0 | 0.2 | 1.8 | 1.9 |
| send | 75 | 75 | 0 | 2.3 | 4.9 | 13.8 |
| sweep | 28 | 28 | 0 | 0.9 | 11 | 17.5 |
| sync | 60 | 60 | 0 | 1.8 | 6 | 13.4 |

## Recommendation

**Keep the current limits.**

- Memory, response times and queue waits all stayed within bounds.

## Load assumptions (per busy hour)

| Stand-in for | Jobs/hour | Each job | Why |
|---|---|---|---|
| send | 150 | 1.5 s waiting, 30 ms CPU, 512 KB | 50 campaigns x ~30 emails a day, sent over ~10 sending hours; ~1.5 s Gmail API call |
| sync | 120 | 1.0 s waiting, 30 ms CPU, 512 KB, 10 limit keys | 10 Gmail accounts, a push notice about every 5 minutes each; one sync per account at a time |
| draft | 75 | 10.0 s waiting, 50 ms CPU, 1024 KB | about half the sends are follow-ups drafted just in time; ~10 s LLM call each |
| find | 9 | 180.0 s waiting, 400 ms CPU, 8192 KB, 50 limit keys | 50 campaign refills every 6 hours; ~3 minutes of directory searches each |
| enrich | 9 | 300.0 s waiting, 300 ms CPU, 4096 KB | one enrichment run per refill; ~5 minutes of email finding and verification |
| sweep | 56 | 1.0 s waiting, 50 ms CPU, 1024 KB | send dispatch every 2 min, follow-up dispatch every 5, LinkedIn tick every 10, Gmail poll and enrichment recovery every 15 |
