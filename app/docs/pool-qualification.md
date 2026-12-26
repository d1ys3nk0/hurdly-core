# Pool qualification batches

Create a candidate route batch from imported sources and keep it open while its routes are in use. A standalone `Pool.Survey` creates a fresh measurement scope on every call. To share measurements among distinct pools in one survey wave, pass the same `Round` to `SurveyRound`; a pool cannot use that round twice. Each round owns a bounded cache and never reads an earlier round's cache. Equivalent probe rounds for the same candidate can share measurements, while each pool evaluates its own profile thresholds. Candidates on different routes are measured independently.

Closing a batch waits for ongoing evaluations and prevents new qualification through its candidates. Closing does not update snapshots already published by pools: the consumer must withdraw those snapshots before closing the batch. `PreviouslyHealthy` is only a scheduling hint and never supplies eligibility.
