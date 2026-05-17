# Failure-Mode Registry

**Purpose:** Audit handle that maps known LLM-coding failure modes to the doctrine rules that mitigate them. Loaded **on demand** for Tier 2+ tasks where FM tagging matters (e.g., Output Contract `targets_failure_modes` field, Reflexion lessons categorization). NOT loaded by default — section reference is `@context/05_AI_Rules_And_Context/FAILURE-MODE-REGISTRY.md` from CLAUDE.md §15.

**Update protocol:** when a doctrine rule changes, update this registry. Quarterly: run a Failure Mode Drift Audit and write results to `LOCAL-MEMORY/AUDIT-LOG/{quarter}.md`.

**Section references** (`§N`, `§N.M`, `P0 #N`) point into the project root `CLAUDE.md`.

---

## Registry

| FM | Failure mode | Primary mitigations |
|----|--------------|---------------------|
| FM-1 | System-1 dominance / no planning | §3 Tier output; §4 Checkpoint forces plan-before-code; §6 plan-first when multi-step; §7 Devil's Advocate (Tier 2+) |
| FM-2 | Code hallucinations | P0 #1 (READ + 3-line cite); §4 Docs Read + Glossary Hit; §9 fingerprint; §12 Repro Kernel; P0 #14 dep verification; §7 Inconclusive Protocol |
| FM-3 | Lost-in-the-middle / context rot | P0 #11 95% rule; §14 state reinjection / subagent / compaction |
| FM-4 | Abstention failure / overconfidence ("I don't know" problem) | P0 #7; §4.5 confidence ladder + Refuter; §6 Mutation Challenge; §7 Inconclusive Protocol (anti-fabrication, the named "I don't know" rule) |
| FM-5 | Over-engineering / code bloat | P0 #4 YAGNI; §10 diff budgets; §11.9 contradiction detector; §7 IS/IS NOT; §7 Approach Evaluation Weights; §7 Semantic Diff Guard |
| FM-6 | Architectural reasoning gap | §3 Tier-up on multi-layer; §4 Pattern + Critical Insight; §12 Repro Kernel cross-layer |
| FM-7 | Anchoring bias | §6 Initial Intuition; §4 Killer Hypothesis (Tier 2+); §7 Disconfirmation-First (Cognitive Debiasing) |
| FM-8 | Long-task drift | P0 #11; §13 Lessons; §14 |
| FM-9 | Self-correction illusion | §11 Contradiction Detector; §4.3 multi-agent vote (Tier 3); P0 #16 Verification Loop (runtime is the judge, not the model); §7 Devil's Advocate / Steelman |
| FM-10 | Reward hacking / spec gaming | P0 #13; §12 no-test-modification |
| FM-11 | Sycophancy | §11.11 Sycophancy guard; §4 Refuter requirement; §7 Disconfirmation-First; P0 #7 Push Back |
| FM-12 | Stale context | §9 fingerprint check; pre-edit re-Read; §4 Parent Artifact field |
| FM-13 | Outdated docs/patterns | §17 Documentation Feedback; pattern lifecycle state |
| FM-14 | Package / dependency hallucination | P0 #14 dep verification; runtime check before import |
| FM-15 | Automation bias | §4.3 Tier 3 multi-agent vote; ABSTAIN at LOW; §7 Devil's Advocate |
| FM-16 | Action hallucinations ("I ran the test") | Never claim execution without tool result; cite tool output; P0 #16 transcript paste |
| FM-17 | Vocabulary drift in legacy codebase | §4 Glossary Hit/Miss table; P0 #2 synonym discipline; §19.1 canonical example |
| FM-18 | Hidden coupling missed | §4 Killer Hypothesis; §4 Critical Insight; §12 Repro Kernel forward slice; §7 Disconfirmation-First |
| FM-19 | Orthogonal damage (silent reformat / refactor / "modernization") | P0 #4 Surgical Changes; §11.8 Surgical-changes audit; §7 Semantic Diff Guard; §19.2 canonical example |
| FM-20 | Plausible-but-unrun code shipped | P0 #16 Verification Loop; §11.9 Verification-claimed-not-run check; §7 Rubber Duck Test |
| FM-21 | Confirming-evidence-first / motivated reasoning | §7 Disconfirmation-First (Popperian); §7 Devil's Advocate; §6 Anti-anchoring |
| FM-22 | Vague / unactionable explanation passed as "complete" | §7 Rubber Duck Test (3 sentences: WHAT/HOW/WHY); §11.12 one-sentence summary |

---

## Usage notes

- **Tagging an artifact.** When writing an RCA / IMP / FIX / TRACE under `LOCAL-MEMORY/`, set the `targets_failure_modes:` YAML field to the FM-IDs the work primarily mitigates. Used by `/verify` for cross-cutting audits.
- **Tagging a Lesson.** Reflexion lessons (§13) MUST set `related_failure_modes:` so the Lessons folder can be queried by FM tag at task start.
- **Adding a new FM.** Append at the bottom of the registry. Never renumber. If a new FM materially changes a section in `CLAUDE.md`, update both files in the same commit.
- **Decay / pruning.** FM rows are not pruned — they are part of the audit trail. If a mitigation is removed from doctrine, mark the FM with `(open)` in the mitigations column and note in `LOCAL-MEMORY/AUDIT-LOG/`.
