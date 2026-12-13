# SRE Plane

SRE Plane is a reliability control plane for AI data centers. The MVP helps operators answer two questions. **Which NVIDIA GPU machines need attention? What can we learn by testing one of them?**

An SRE responsible for several racks can narrow the fleet by label, see which machines have faults or missing evidence, and inspect a single node. They can check GPU and host resource use, inspect processes and follow kernel or NVIDIA driver logs. Once the machine is reserved for maintenance, they can request an invasive DCGM test. After an intervention, the SRE requests a new evaluation to verify the outcome.

[NVIDIA Health Validation](https://docs.nvidia.com/health-validation/getting-started/overview) evaluates one node at a time. SRE Plane makes those results visible across machines, records when each observation was made and identifies gaps in coverage. Operators decide how to respond. A healthy snapshot does not guarantee that a future workload will succeed.

The [V2 MVP requirements](docs/requirements/v2.md) define the release. The [roadmap](docs/roadmap.md) keeps longer-term ideas separate.
