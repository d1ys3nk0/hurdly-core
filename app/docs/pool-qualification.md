# Pool qualification batches

Create a candidate route batch from imported sources for one qualification round. Use its bound candidates with each pool that participates in that round. Each batch owns its engine and a fresh, bounded measurement cache; it never reads another batch's cache. Equivalent probe rounds for the same candidate can share measurements, while each pool evaluates its own profile thresholds. Candidates on different routes are measured independently.

Keep the batch open while pools survey and while its routes are in use. Closing waits for ongoing evaluations and prevents new qualification through its candidates. Closing does not update snapshots already published by pools: the consumer must withdraw those snapshots before closing the batch. Create a new batch for a later round. `PreviouslyHealthy` is only a scheduling hint and never supplies eligibility.
