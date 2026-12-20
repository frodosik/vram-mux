## Purpose

Age expiration is role-aware: intermediate fork points (`prefix_alias`) expire on a short,
configurable retention that matches the fork window they serve, while conversation tips
(`last_key`) and compaction roots (`root`) keep the long `--retention-days` window.

## ADDED Requirements

### Requirement: Split time-to-live by role
The prune pass SHALL expire files by role-aware age limit: `prefix_alias` files expire after
`PrefixMaxAge` (`--prefix-retention-hours` / `PREFIX_RETENTION_HOURS`, default 48, `0` disables
the split and falls back to `MaxAge`), and `root` and `last_key` files expire after `MaxAge`
(`--retention-days`, default 7 days). `PrefixMaxAge` SHALL be applied only when it is strictly
shorter than `MaxAge` (or `MaxAge` is disabled), so a longer prefix value never extends prefix
life.

#### Scenario: Fork point expires early
- **WHEN** a `prefix_alias` file has been unused for 48 h with `--retention-days=7`
- **THEN** the age pass deletes it with reason `age`

#### Scenario: Tip and root survive the prefix window
- **WHEN** a `last_key` file and a `root` file are the same 48 h old
- **THEN** the age pass keeps them; they expire only after 7 days of non-use

#### Scenario: Split disabled
- **WHEN** `--prefix-retention-hours=0`
- **THEN** every role expires at `MaxAge` exactly as today

#### Scenario: Longer prefix value is never applied
- **WHEN** `PrefixMaxAge` is set longer than `MaxAge`
- **THEN** `MaxAge` governs every role; prefixes gain no extra life

### Requirement: Age pass runs before the size pass
The periodic prune pass SHALL run the role-aware age expiration first, then the size-cap
pass, and the age pass SHALL scan tracked files in the deterministic oldest-use-first order.

#### Scenario: Order of passes
- **WHEN** a prune pass finds both expired files and a total above the size cap
- **THEN** expired files are dropped with reason `age` first, and remaining files above the
  cap are dropped by score with reason `size`
