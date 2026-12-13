# Roadmap

The [V2 MVP](requirements/v2.md) covers fleet health, typed GPU and host inspection, approved logs and invasive DCGM diagnostics. The following ideas are outside the release. Their order and delivery are undecided.

| Future operator question | Possible capability |
| --- | --- |
| How has this machine changed? | Historical metrics, logs and diagnostic runs in external stores |
| Why is this GPU slow? | Disk, network and fabric diagnostics, additional DCGM profiles and support bundles |
| Which machines share a failure domain? | Rack, network and power topology, cross-machine correlation |
| Which jobs are affected? | Scheduler and workload integration |
| Can we investigate a fleet safely? | Bounded multi-machine diagnostics and scoped AI-agent tools |
| Can we automate recovery? | Approval policies, quarantine, drain and requalification workflows |

Revisit these only when an operator workflow requires them. The MVP uses Machine and DiagnosticRun resources, Kubernetes RBAC and the existing audit database.
