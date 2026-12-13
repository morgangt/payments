"""Demo and test receiver of payment webhooks (spec §7.1, §8.1).

The mock verifies the §7.1 receiver contract, records every event once in its own SQLite
file and exposes read-only counters for smoke and E2E checks. It has no access to the
payments database or the broker (§7.3): only pure helpers of ``payments`` are imported.
"""
