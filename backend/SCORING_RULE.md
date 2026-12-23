# How the probe is scored against the teachers' labels

Fixed on 2026-12-22. This rule decides how the answers in the two held-out runs
(Llama 3.1 8B and Claude Opus 5.5) count against the teachers' labels.

**What was known when it was written.** Both runs were finished and their
answers had been read. No teacher label had been seen: all four local sheets
were blank. The rule is therefore independent of the labels, but not of the
system's answers, and the paper should say so.

**Changes.** Once the first filled sheet is opened, nothing here changes. If a
case turns up that the rule does not cover, it is reported beside the results
and not used to rewrite them.

## 1. Which cases count

- Results come from the held-out sheets (`H001`-`H090`) only. The first set
  (`A001`-`A090`) is development data and is never pooled with them.
- A case is scored when both teachers labelled it. Blank rows are not scored,
  and the number of scored cases is reported.
- A case where the settled finding is that the **reference query is at fault**
  is dropped, as the protocol promised the teachers. The number is reported.

## 2. Notes count, because the label list has a gap

The system can name an extra join and a boundary slip. The teachers' list has
no label for either, so a teacher who sees one can only write `OTHER` or
`WRONG_UNDIAGNOSED`, and possibly a note. Ignoring notes would leave two of the
three families without a result.

Every note is given one code before any scoring:

| Code | The note says |
|---|---|
| `EXTRA_JOIN` | the submission joins a table that is not needed |
| `BOUNDARY` | a comparison includes or excludes the edge value wrongly (`>` for `>=`), or its limit is off by one |
| `OTHER_CAUSE` | some other specific cause |
| `REFERENCE_FAULT` | the reference query does not answer the task |
| `NONE` | none of these |

- The person coding sees only the item number, the label and the note. They do
  not look at the query, the answer key or any system answer.
- Code what the note says, not what the teacher probably meant. In doubt, `NONE`.
- A code needs a note behind it. The scorer refuses a cause the teacher did not
  write down, and it refuses to run while any note is uncoded.
- The coded file is kept, so that anyone can check it.

## 3. Settling the two teachers

Labels are translated to the system's names first, so `IN_vs_EXISTS` and
`NOT_IN_vs_NOT_EXISTS` are the same finding. Then, in order:

1. What **both** teachers gave is the settled finding, whether it was their
   first or a later label.
2. If they share nothing, a third teacher's answer settles it.
3. If there is no third answer, and both say the submission is wrong for a
   reason not on the list but only one says which reason, the case is settled
   as "wrong, cause not stated".
4. Otherwise the case is **unresolved**. It is left out of the table and the
   number is reported.

Agreement between the teachers (Krippendorff's alpha and raw agreement, from
`external/spider/adjudication.py`) is always computed on the labels exactly as
they were sent, never on the settled findings.

## 4. How each answer counts

*Named* means the system released a specific diagnosis. *Fix only* means it
released a checked repair under `Other-Candidate-Cause`, with no diagnosis.
*No answer* covers rejections and every kind of abstention.

| Teachers' settled finding | Named | Fix only | No answer |
|---|---|---|---|
| A cause, and the system named the same one | correct | - | - |
| A cause, and the system did not name it | **wrong** | fix only | missed |
| Wrong, cause not stated | unconfirmed (1) | fix only | held back |
| The submission is correct, or the task is ambiguous | **wrong** | **wrong** | held back |

(1) Unconfirmed only for the extra join and the boundary slip, which the list
does not contain. If the system named a cause that *is* on the list, the
teachers have ruled it out, and the answer is wrong.

Three points behind the table:

- **Fix only is neither right nor wrong**, because it makes no diagnosis to
  compare. It has its own column and never raises recall.
- **It is wrong when nothing needed fixing.** A fix-only message still tells
  the student that their query is wrong.
- **Near misses are wrong.** For example, a boundary slip that both teachers
  labelled `MISSING_WHERE`, without a note about the boundary, counts against
  the system.

## 5. The numbers reported

Per family and per model, always with the counts beside them:

- **Recall** = correct / cases whose settled finding is a cause the system has
  a name for. Fix-only and missed cases stay in the denominator.
- **False-label rate** = wrong / (correct + wrong).
- **Worst-case false-label rate** = the same, with every unconfirmed answer
  counted as wrong.
- **Fix-only rate** = fix only / cases.
- **Abstention rate** = no answer / cases.
- **Abstention precision** = no-answer cases settled as `AMBIGUOUS` or
  `WRONG_UNDIAGNOSED` / no-answer cases. This is the paper's definition, with
  one restriction: a case where the teachers' notes name the cause does not
  count, since the cause could be known.

The per-family rows are the result. The combined row describes the 90 sampled
cases only, because the sample has 30 per family and the full set does not.

The same table is also computed against each teacher alone. If the conclusion
depends on which teacher is used, the paper says so.

## 6. What to expect

Because the answers are already known, these limits are known too. In the
90-case sample, F3b has 14 fix-only answers from Claude and 17 from Llama, so
F3b recall cannot exceed 13 and 4 of the 30 cases. Llama released nothing in
F3a, so its recall there is zero whatever the teachers say.

If the teachers write few notes, most F3b and F3c answers will be unconfirmed.
That would be a limit of the label list, and must not be reported as agreement.

## Commands

    python -m backend.teacher_findings --rater1 S1.csv --rater2 S2.csv \
        [--rater3 S3.csv] --out CAUSES.csv
    # fill the `cause` column of CAUSES.csv, then
    python -m backend.probe_score RUN --rater1 S1.csv --rater2 S2.csv \
        [--rater3 S3.csv] --causes CAUSES.csv --key KEY.csv
