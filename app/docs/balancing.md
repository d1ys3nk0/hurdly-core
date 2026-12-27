# Adaptive balancing

Each pool counts its own active flow leases by qualified candidate identity. Least-connections selects the eligible member with the fewest leases, breaking ties by identity. Closing a lease more than once has no additional effect.

Weighted selection uses smooth weighted round robin over eligible members. It derives a weight from the latest completed qualification: the percentage of successful target rounds (including optional targets), multiplied by the fastest eligible member's median successful duration divided by the member's median duration as a percentage. The latency percentage is clamped to 10–100; the success percentage is clamped to 1–100. The product is divided by one plus current pool load, with a minimum weight of one. Members without a valid measured duration or completed successful probe are excluded. Credits are bounded and removed when members leave eligibility. Identity breaks ties. These measurements describe the qualification profile, not a long-term availability guarantee.

A profile can enable `dynamic_ranking` to update active members from their last five successful recovery checks. The fastest strategy retains the current member until another member is at least ten percent faster. Existing connections remain bound to their selected member.
