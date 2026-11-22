## Purpose

Defines the store's two-level session index: last-key checkpoints in `entries`, turn-boundary prefix aliases in `prefixes`, their disjointness across restarts, the prompt-bound rule, chain-wide coverage, disk verification, and the `Stats` equals disk accounting.

## ADDED Requirements

### Requirement: Startup rebuild keeps last-key entries and prefix aliases disjoint
At startup the store replays the chain side index. Every superseded ancestor entry promoted to the prefix index MUST be removed from the last-key index, and the promotion MUST happen only after the whole replay, so that no line of the side index loses a lookup, touch, or adoption input that a later line needs. After `Load()` finishes, the set of last-key entries and the set of prefix aliases share no entry, exactly as they do at runtime after every commit.

#### Scenario: Restart after a committed chain and a fork
- **WHEN** a chain `K0 → K1 → K2` and a fork `K0 → K1 → K2b` are committed, the folder is closed, and the store is loaded from disk
- **THEN** the entries for `K0` and `K1` are prefix aliases only, not last-key entries
- **AND** `K2` and `K2b` are last-key entries only, not prefix aliases
- **AND** `Stats` equals the files and bytes present on disk

#### Scenario: One parent shared by many fork lines
- **WHEN** a key is the parent of several chain lines (several subagent forks from the same turn)
- **THEN** its entry is promoted to the prefix index exactly once, after the replay
- **AND** the replay resolves every line, including a line whose own last key equals a promoted parent key

#### Scenario: Lines of gone files
- **WHEN** a chain line names a file that is absent, renamed, or pruned
- **THEN** that line is dropped from the side index at startup, and no alias is created from it

### Requirement: Chain-wide coverage within a token gap
The store SHALL answer whether a conversation is already on disk at ANY ancestor key: descending the request's key list from the last key to the root, a file counted for coverage must be indexed in namespace and fingerprint asked for, its token count must be no deeper than the requesting conversation's `currentTokens`, it must exist on disk with its indexed size, and `currentTokens` minus its token count must be below `maxGap`. A request with no keys, `currentTokens ≤ 0`, or `maxGap ≤ 0` is not covered. No candidate whose gap is at least `maxGap` is verified on disk. The descent MUST continue past a key whose file is deeper than the conversation and past a key whose gap is at least `maxGap`: coverage is decided by any valid in-gap ancestor, not by the first key examined.

#### Scenario: Ancestor within the gap
- **WHEN** the parent was saved at 100,000 tokens, a child fork grows to 100,800 tokens, and `maxGap` is 4,096
- **THEN** the child is covered (gap 800 < 4,096), and no save is required for the child

#### Scenario: Ancestor beyond the gap
- **WHEN** the parent was saved at 100,000 tokens and a long-running child grows to 105,000 tokens with `maxGap` 4,096
- **THEN** the child is not covered (gap 5,000 ≥ 4,096) and is saved

#### Scenario: Growth exactly at the gap is saved
- **WHEN** the deepest ancestor checkpoint is exactly `maxGap` tokens behind the conversation
- **THEN** the conversation is not covered and is saved (`currentTokens − file tokens < maxGap` is the coverage rule, and `=` is not)

#### Scenario: A deeper ancestor never covers a shorter conversation
- **WHEN** a 20,000-token conversation shares a root key whose only file holds 116,000 tokens
- **THEN** that file is ignored, the conversation is not covered, and the descent continues to shallower keys

#### Scenario: Descent continues past a deep root to a shallower in-gap ancestor
- **WHEN** a child at 100,800 tokens has a parent checkpoint at 100,000 tokens in its chain and a chain root whose file holds 116,000 tokens, with `maxGap` 4,096
- **THEN** the child is covered through the parent checkpoint, and the deep root file is never counted

#### Scenario: Non-monotonic token counts along the chain
- **WHEN** a shallower key's file holds more tokens than a deeper key's file (a loose token estimate), and the only valid in-gap candidate is the shallower key's file
- **THEN** coverage is reported through that candidate; the scan never assumes token counts rise along the chain

#### Scenario: Namespace and fingerprint isolation
- **WHEN** a file for the same key exists under a different namespace or fingerprint
- **THEN** chain-wide coverage never counts it

### Requirement: Coverage verifies the file on disk
A candidate counted for coverage MUST be stat'd, and a file that is missing or whose size differs from the index MUST be dropped from the index (with its aliases, reason `changed`) and the descent MUST continue. An indexed entry whose file is gone must never suppress a save, so the conversation ends with a real file on disk.

#### Scenario: Ancestor deleted externally
- **WHEN** the only ancestor within the gap has been deleted from the folder
- **THEN** its entry is dropped, the descent finds nothing else, and the conversation is saved

#### Scenario: Ancestor size changed
- **WHEN** the only ancestor within the gap has a file size that differs from its indexed size
- **THEN** its entry is dropped for the same reason, and the conversation is saved

### Requirement: A key shared by a boundary alias and a last-key file survives startup
At runtime a turn-boundary alias and a last-key file can share a key, and evicting one must never drop the other. At startup the store keeps exactly one file per key — the longer — and removes the other as a duplicate; a chain line naming the removed file is filtered, and the prefix alias for that key MUST point at the surviving entry. After startup the key's last-key slot is empty, `Stats` stays equal to the disk, and the prompt bound applies to the alias: a requesting prompt shorter than the surviving file's token count does not restore it, and a longer prompt finds it.

#### Scenario: Two files of one key at startup
- **WHEN** a key has files of 10,000 and 20,000 tokens and a chain line names the 10,000-token file
- **THEN** the 10,000-token file is removed as a duplicate, the alias for the key points at the surviving 20,000-token entry, the last-key slot for the key is empty, and `Stats` equals the disk

#### Scenario: Prompt bound on the surviving alias
- **WHEN** a lookup asks for the key with a prompt of 12,000 tokens
- **THEN** the 20,000-token alias is skipped
- **AND** when the prompt is 25,000 tokens, the lookup finds the alias

### Requirement: Legacy-namespace lines rebuild the legacy index only
A chain line with an empty namespace MUST alias only the legacy (namespace `""`) index, never a namespaced index. When a legacy file is adopted into a namespace, its prefix aliases are re-keyed into that namespace, so parity with runtime holds before and after adoption.

#### Scenario: Adopt re-keys the aliases
- **WHEN** a legacy chain line has aliased a legacy key, and `Adopt` moves the legacy file into a namespace
- **THEN** the alias for that key is keyed under the adopted namespace and points at the same entry

### Requirement: Exact-key coverage gate is preserved
The store SHALL keep answering, for a conversation's own last key, whether a file of at least a given token count is indexed. The last-key gate checks only that key and never an ancestor. Sharing only an ancestor key with a deeper old session must not mark a conversation as on disk.

#### Scenario: A new session sharing the chain root
- **WHEN** a fresh 3,300-token session shares only the root key of an existing 116,000-token session
- **THEN** the exact-key gate reports the new session not on disk

### Requirement: Index accounting stays equal to disk
Every file the store indexes, in `entries` or in `prefixes`, MUST be counted exactly once, and `Stats` MUST equal the number and total size of the store's files on disk, at startup and after the disjoint rebuild.

#### Scenario: Stats after restart
- **WHEN** the store is loaded from a folder holding last-key files and prefix aliases
- **THEN** `Stats` reports each file once, and the count equals the files present
