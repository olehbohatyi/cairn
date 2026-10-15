# Design note: a currency on `Node.Effect` (needs sign-off; not implemented)

## What is wrong today

`Node.Effect(id, run, outputSchema)` carries no currency, so the graph cannot say what currency its nodes spend
in. A budget ceiling in EUR over a graph of `Llm.node`s (which price in USD, hard-coded in `Model.cost`) is found
out at run time, late:

- `Budget.check` starts from `spentSoFar`, which is `Money(0, ceilingCurrency)` when nothing is committed, so the
  first pre-check compares like with like and passes.
- `Llm.node`'s pre-call bound compares `worst` (USD) to `headroom` (EUR); a mismatch makes the comparison `Left`,
  which the code treats as "do not refuse" (`worst.compare(room).exists(_ > 0)`), so the first model call goes out.
- The call's spend (USD) is committed. Only then does the post-commit check sum USD against a EUR ceiling and fail
  `BudgetCurrencyMismatch`. One node's spend has been paid for a run that could never have been compared.

## Proposal

1. A field `currency: Option[String] = None` on `Node.Effect`, additive with a default (as `Verify.timeout` was), so
   the 97 constructor sites in the repository that build an `Effect` positionally by name and schema keep compiling.
   `None` means "spends nothing, or does not say".
2. `Llm.node` sets it: `Some(model currency)`. That needs a `currency` on `Model` (today the string `"USD"` lives
   inside `Model.cost`), one new field with the same value for the four existing models.
3. `Interpreter.run`, after the bind and before any node, collects the currencies of every `Effect` with
   `Path.walk` and, if a `Budget` is in force, compares each with the ceiling's. A difference fails the run before
   anything ran, as `GraphError.BudgetCurrencyMismatch(rootId or the node's id, CurrencyMismatch(spend, ceiling))`.
   No new error case.
4. The fingerprint's `effect` line gains the currency (`-` for `None`). `Fingerprint.Version` goes from 1 to 2.

## What it closes, and what it does not

Closes: the one node's spend before the mismatch is reported; and, for graphs built from `Llm.node`, the branch of the
pre-call bound that skips on a mismatch (it can no longer be reached, because the run is refused first).

Does not close: spend by a `Loop`'s `accept` or a `Verify`'s `judge` that calls a model, because those are closures
and their currency is invisible to the graph; and an `Effect` with `currency = None` that reports spend through
`Cost.report`. The run-time check stays for both. The note on `Node.Effect` in `CLAUDE.md` already says the static
check needs this field; it never promised the closures.

## Cost of doing it

- An existing ADT case changes (not a seventh case, so the rule against a new constructor is not broken, but every
  interpreter that pattern-matches `Effect` sees a new field). In `core/src/main` only `Interpreter` matches it.
- `Fingerprint.Version` 2: every stored run bound with version 1 reads as `FormatChanged` and needs a `rebind` before
  it can run or be decided (documented under "Deploy consequence"). The Postgres schema stamp does not change, since
  the text is stored in one column. Nothing is deployed, so this is the cheapest time; it gets more expensive with
  every suspended run that exists.
- Literal pins to change: the literal examples in `FingerprintSpec`, `PositionDriftSpec` if it
  reads the text, and the stall and gate specs that build fingerprints by hand.
- A new currency in a custom node is a string the library does not validate (`"usd"` against `"USD"`); decide whether
  `Money`'s currency stays an unchecked string (today's behaviour) or becomes a small value type. Not decided here.

## Alternatives

1. Do nothing: run-time detection only, with one node's spend wasted on a misconfigured budget. Costs nothing and is
   documented already.
2. Check at the first pre-call only: make the pre-call bound refuse on a mismatch instead of skipping. No ADT
   change, no fingerprint change; it closes the `Llm.node` case for the first call but leaves custom nodes and the
   closures as they are. This is the smallest change that removes the wasted spend for the library's own LLM nodes,
   and it is worth considering before the field.
3. A currency on `Budget.within`'s configuration only, with `Llm.node` checking its own model against it: the same
   effect as alternative 2 with a clearer message.

## Recommendation

Alternative 2 closes the observed problem at a fraction of the cost. The field is worth its fingerprint bump only if
static validation of custom nodes matters before 0.1.0; nothing in the three reference scenarios needs it. Decision
and sign-off are yours.
