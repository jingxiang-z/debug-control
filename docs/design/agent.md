# Agent design

[H1–H3](../requirements/v2.md) use the [NVIDIA Health Validation Go library](https://github.com/dsx-ai-factory/health-validation) inside the existing agent process. Pin a compatible module version in Go dependencies and isolate its public collection and evaluation APIs behind an agent-local adapter. Consume the typed node verdict directly. Do not invoke the validator CLI, parse its stdout or call a separate validation server.

## Lifecycle

- Start the scheduler from the agent lifetime context, outside the gRPC reconnect loop. Initialize the configured NVIDIA collectors and catalog locally. Run immediately, then jitter recurring checks to spread fleet load.
- Route scheduled checks and [refresh requests](diagnostics.md) through one coordinator. Skip redundant ticks while busy. A joining caller waits for the same result.
- On timeout, report an evaluation error and keep serving heartbeats. A native call can outlive its deadline. Retain the concurrency guard until it returns, discard its late result and avoid accumulating blocked workers.
- Keep the latest attempt and last valid summary in memory across reconnects. Replace superseded reports. Stop scheduling on shutdown and release library resources when idle.

## Active diagnostic handlers

Implement the [built-in catalog](diagnostics.md#built-in-catalog) as reviewed handlers. Prefer native libraries and structured OS interfaces. If a handler needs a utility, fix its executable and argument construction in code, invoke it directly and return only the defined fields. Never forward caller-supplied commands, flags, environment variables or paths. Enforce deadlines and result bounds locally. Adding an operation or source requires code review, tests and an agent release.

Keep approved log streaming separate from the legacy unrestricted log handler. Reject unsupported operations on older agents without falling back to generic exec or arbitrary file reads.

Dispatch live inspection and DCGM diagnostics separately from the periodic evaluator. Only an explicitly authorized invasive request may reach the DCGM diagnostic runner. Enforce [exclusive access](diagnostics.md) locally. Serialize conflicting GPU collection and invasive testing. Skip conflicting ticks while a test runs and reject conflicting refreshes as busy. Continue heartbeats, let prior health expire normally and resume periodic checks after confirmed termination.

## Host prerequisites and tests

Verify the pinned version's Linux and cgo requirements, GPU visibility, NVIDIA driver, NVML, DCGM client and hostengine, sysfs and journal access for enabled checks. Some collectors use host utilities such as `journalctl`. See [NVIDIA's integration guidance](https://docs.nvidia.com/health-validation/operating/integration).

Use a fake evaluator and clock for deterministic tests. On a GPU host, run the real adapter without the Health Validation executable and compare the typed verdict with the published summary from the same run.
