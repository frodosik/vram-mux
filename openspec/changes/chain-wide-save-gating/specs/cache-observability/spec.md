## Purpose

Defines what the cache records about the cost of its decisions: the re-prefill token metric for misses, save-skip reasons with their structured log fields, so operators can measure what a swap costs and what gating saves.

## ADDED Requirements

### Requirement: Re-prefill metric counts prompt tokens
The `vram_mux_re_prefill_tokens_total` counter SHALL record the estimated prompt token count of a request that ran with no copy to restore — `len(body) / BodyDivisor` for an engine that reports no token count — on the `no_copy` and `restore_failed` miss paths. It MUST NOT record the number of chain keys. When the body estimate is unavailable (`BodyDivisor` 0), the counter SHALL record 0, never the key count.

#### Scenario: Miss on a 100-key chain
- **WHEN** a keyed request with a body estimated at 20,000 tokens finds no copy on disk or in RAM
- **THEN** `vram_mux_re_prefill_tokens_total` increases by 20,000, not by 100

#### Scenario: Restore fails
- **WHEN** a file is found on disk and the engine refuses the restore
- **THEN** the same prompt-token estimate is added to the counter

#### Scenario: No estimate available
- **WHEN** `BodyDivisor` is 0 and a request misses
- **THEN** the counter is not incremented with the key count

### Requirement: Skip reasons and log fields are observable
Every chain-wide skip SHALL be counted in `vram_mux_saves_skipped_total` with reason `covered_chain`, and every `save skipped` log line SHALL carry the trigger (`switch`, `yield`, `idle`) and the effective maximum gap, next to the existing reason and token fields. The exact-key skip keeps reason `on_disk`. Operators can read, from logs and metrics, how much the gating skipped and for which trigger.

#### Scenario: Chain-wide skip in metrics and log
- **WHEN** a switch-away save is skipped by the chain-wide gate
- **THEN** `vram_mux_saves_skipped_total{reason="covered_chain"}` increases by one
- **AND** the log line carries `reason=covered_chain`, the trigger, and the effective gap

#### Scenario: Existing reasons unchanged
- **WHEN** a save is skipped by the exact-key gate
- **THEN** the reason stays `on_disk` and no `covered_chain` sample is counted

### Requirement: Gating effect is measurable in production
The change SHALL be verifiable on the production box by rate of change of existing counters: `vram_mux_saved_bytes_total` and `vram_mux_saves_total` per hour, `vram_mux_saves_skipped_total{reason}` per reason, `vram_mux_restores_total` and `vram_mux_restore_seconds`. `vram_mux_re_prefill_tokens_total` measures misses only (the `no_copy` and `restore_failed` paths) and stays flat under gating: a skipped save is paid inside a **successful** restore, as prompt tokens minus restored tokens, visible in the `restore` log line and `/requests`, not in the prefill counter. No new counter beyond `covered_chain` as a label value is introduced.

#### Scenario: Writes drop, the trade is read from skips and restores
- **WHEN** the gating is active on the production workload
- **THEN** the hourly write rate drops, `covered_chain` skips appear, and the skipped growth shows as prompt tokens minus restored tokens on successful restores (log and `/requests`), not in `re_prefill_tokens_total`
- **AND** `re_prefill_tokens_total` keeps measuring miss cost only, so its change reflects miss behavior, not gating
