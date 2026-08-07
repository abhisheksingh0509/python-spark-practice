# Day 30 — Full mock round (self-administered, 90 minutes)

Set a timer for each block. Speak your answers out loud — the gap between "I know this" and "I can say
this fluently in 90 seconds" is the entire interview.

---

## Block 1 — Coding, 25 min

**Problem.** From `data/orders` and `data/order_items`, produce one row per `(customer_id, month)` with:
`revenue`, `order_count`, `avg_basket_size` (items per order), and `revenue_rank_in_country`
(dense rank, highest first). Rules: exclude `CANCELLED` and `RETURNED`; deduplicate `orders` on
`order_id` keeping the latest `updated_at`; treat NULL `amount` as 0; drop orders with a NULL
`customer_id` into a rejects count that you report.

Do it in PySpark, then in Spark SQL. **Before typing, say your assumptions out loud.**

**Self-grading checklist**
- [ ] Deduped *before* aggregating (otherwise revenue is inflated by 2%)
- [ ] Deterministic tiebreaker in the dedup window
- [ ] Filtered status before the join, not after
- [ ] Named the risk that joining `order_items` multiplies order rows, and handled the two grains
      separately (aggregate items to order level first, then join)
- [ ] Reported the NULL-customer rejects instead of silently dropping them
- [ ] Country comes from the customer dimension — did you pick the *current* snapshot deliberately?
- [ ] No window without `PARTITION BY`
- [ ] Can explain the physical plan you'd expect: how many shuffles and why

---

## Block 2 — Spark deep dive, 20 min

Answer out loud, no notes.

1. "Stage 7 takes 40 of 52 minutes. 199 of 200 tasks finish in 8 s, one takes 39 min." Full diagnosis and
   ranked fixes.
2. Follow-up: "The small side is 4 GB — you can't broadcast. Now what?"
3. "Explain what physically happens during a shuffle, from map task to reduce task."
4. "Your job worked for 8 months and got 3× slower last Tuesday with no code change. Where do you look?"
5. "When is `coalesce(1)` the wrong way to get one output file, and what do you do instead?"
6. "Why is a Python UDF slow, and what's the ladder of alternatives?"
7. "We're spilling 800 GB. Rank your levers and say why memory is last."

Score yourself: could you name a *measurement* for each claim, or did you assert without evidence?

---

## Block 3 — SQL, 15 min

Write these against `data/` (via `spark.sql` after registering temp views, or DuckDB on the Parquet files).

1. **Churn signal.** Customers whose spend in the last 30 days dropped >50% vs the previous 30 days,
   counting only customers with ≥5 orders in the earlier window. Return customer, both amounts, and the
   pct change.
2. **Streaks.** Each customer's longest run of consecutive *weeks* containing at least one order.
3. **Top-N per group.** Top 3 products by revenue within each category, with ties broken deterministically.
4. **The trap.** Explain why
   `SELECT c.* FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id WHERE o.status = 'COMPLETED'`
   does not do what its author intended, and write the two correct versions (one for each possible intent).

---

## Block 4 — System design, 25 min

Pick the case you rehearsed *least* this month from `system_design/01`–`04`, or use this fresh one:

> "Design the pipeline that produces the training dataset for a fraud model: 500 M transactions/day,
> features must be computed **as of the transaction time** with no leakage from the future, the model is
> retrained weekly, and the same feature logic must serve real-time scoring."

Hard parts to hit: point-in-time correctness (as-of joins against SCD2 dimensions — the leakage question is
the whole point), train/serve skew and the single-definition feature store, backfilling features when the
definition changes, and the label-maturity delay (a chargeback arrives 60 days after the transaction, so
"today's" labels aren't final).

Timebox: 5 min clarify, 10 min design, 10 min hard parts + trade-offs + "what changes at 10×".

---

## Block 5 — Behavioural, 15 min

Deliver each in ≤2 minutes, STAR, **with a number in the Result**. Record yourself once; listen back.

1. A performance win (your Day 18 story — runtime, core-hours, and the guardrail you added).
2. A production data incident you owned: detection, mitigation, root cause, systemic fix. Own the miss.
3. A design decision you argued for, and the trade-off you knowingly accepted.
4. A disagreement with a stakeholder or senior engineer, and what you did when it didn't go your way.
5. Something you introduced that made *other people's* pipelines better, with evidence of adoption.

Also rehearse:
- *"What's the hardest data problem you've solved?"*
- *"What would you rebuild differently today?"*
- *"With AI writing a lot of code now, what's your value?"* — the strong answer is judgment: catching the
  failure modes this repo is built around (skew, idempotency, NULL semantics, silent row loss, cost),
  owning correctness and the bill, and designing systems where there isn't one obviously correct
  implementation. Say it with an example of a generated-code bug you caught.

---

## Scoring

Give yourself a 1–5 per block. Anything ≤3 goes at the top of next week's redrill list. Then write the
three questions you fumbled into `LOG.md` and re-answer them cold in 48 hours — spaced repetition is the
only part of this plan that actually moves retention.
