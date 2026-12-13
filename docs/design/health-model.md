# Machine health model

The [MVP health rules](../requirements/v2.md#health-rules) define the mapping. Store these separate facts under Machine status.

| Fact | Meaning |
| --- | --- |
| Connectivity | Agent session state and last heartbeat |
| Latest attempt | Run ID, completion time and success or error reason |
| Last valid verdict | Observation time, NVIDIA severity, coverage and bounded findings |
| Current health | Derived phase, reason and expiry time |

An NVIDIA UNKNOWN verdict is a valid observation. An evaluation error produces no verdict. Keep the previous evidence in the latter case. Include a truncation indicator when limiting findings and retain the overall severity and coverage.

## Example with a 60-second interval

| Time | Event | Current health |
| --- | --- | --- |
| 12:00:00 | Agent connects, no evaluation yet | Unknown |
| 12:00:05 | PASS | Healthy |
| 12:01:05 | WARNING | Degraded |
| 12:01:15 | Agent disconnects | Degraded, offline |
| 12:03:05 | Two intervals elapsed since the observation | Unknown, stale |
| 12:03:10 | Heartbeat resumes | Unknown, stale |
| 12:03:15 | PASS with a missing sensor | Unknown, incomplete coverage |
| 12:04:15 | Complete PASS | Healthy |
