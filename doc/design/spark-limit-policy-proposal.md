# Proposal: Spark application limit in the v4 entitlement contract

Jira: CWDI-267 (for CWDI-133, CWDI-134 and CWDI-135). Status: **proposal, not agreed**. It needs a decision from the
owners of the entitlement contract before the v4 encoding is frozen (gate 3 in section 12 of
`pdi-license-portal/docs/specs/entitlements/design.md`: "Freeze v4 version/encoding and API names with golden-vector
tests").

## 1. The problem

The Spark add-on (`plugin.spark-engine`) runs a transformation as one Spark application. A customer who buys it expects
to buy a number of applications that run at once, in the same way the core license limits PDI processes. The v4
contract has an instance policy for PDI processes (field 6: max, counting, flags). It has no limit for Spark
applications. CWDI-133 lists metered usage and floating plugin seats as out of phase one, so this needs an explicit
decision and not a quiet addition.

Today's process counting does not fit Spark. A job with 1 driver and 100 executors would use 101 process slots, and
executors need a shared slot folder that a cluster does not have. The runtime change that stops executors from taking a
slot is already implemented (CWDI-268, roles `SPARK_DRIVER` and `SPARK_EXECUTOR`). What is missing is the number to
count against.

## 2. What is proposed

A second policy next to the instance policy, with the same shape, signed inside the v4 payload.

| Field | Representation | Meaning |
|---|---|---|
| Spark application policy | i32 max, u8 counting, u8 flags | max 0 = no limit. Counting: 0 none, 1 declared (shown, not counted), 2 daemon (counted by the daemon that starts the applications). Flags: bit 0 = soft (log an error and run when over the limit), all other bits must be 0 |

Placement: a new field 6a directly after the instance policy (field 6) and before the license kind (field 7). The
decoder rejects a non-zero reserved flag bit, an unknown counting code, and a non-zero max with counting 0, as it does
for the instance policy.

Semantics:

- **One Spark application is one instance.** Sub-transformations, Mapping and Transformation Executor steps inside one
  application are not counted separately. A streaming application holds its slot until it stops.
- **The daemon counts.** At submit it counts the running requests it already tracks (`SessionTracker`) and refuses a new
  run at the limit with a message that names the limit and the running requests. With the soft flag it logs an error and
  runs. It frees the slot when the run finishes, is cancelled or fails. A run the daemon restarts after a failure keeps
  its slot.
- **The Spark limit is separate from the PDI process limit.** Using Spoon or Carte takes no Spark slot, and a Spark
  application takes no process slot.
- **Drivers and executors only verify.** They check signature, term and `plugin.spark-engine` and take no slot.
- **Only the daemon needs the number.** It is a policy read from the signed payload it already verifies. No license
  server and no shared folder.
- **Optional wait.** The daemon can queue a refused run for a configurable time (default 0). This is daemon
  configuration and needs no contract field.

## 3. Why now and not later

An old runtime rejects an unknown payload version (v4 on an old runtime is denied, section 10 of the design). So a
field added after v4 ships needs a v5, and every customer then needs a runtime that understands it. Adding one fixed
field before the encoding is frozen costs a few bytes and a decoder rule. Adding it afterwards costs a version.

## 4. Options

| Option | For | Against |
|---|---|---|
| A. Add the Spark application policy to v4 before it is frozen (**proposed**) | One signed field, same shape as the instance policy, reuses the soft flag and the counting codes. Nothing else changes in grants or catalog | Touches the v4 layout, golden vectors and the issuer. Must happen before the freeze |
| B. Reuse the instance policy with a new counting code "daemon" | No layout change | Mixes two limits in one field. A license cannot have 5 PDI processes and 3 Spark applications. Contradicts the decision that the limits are separate |
| C. Put the limit in the plugin grant (a per-grant parameter) | Keeps core policy untouched | Grants today are only ID plus window. Adding parameters changes the grant format and the "exact ID" rule for every plugin |
| D. No limit now. Ship `plugin.spark-engine` as on or off | No contract change | A customer with one Spark entitlement can run any number of applications. Needs a plan for a later version, which costs a v5 |
| E. Meter usage (executor core-hours) | Fits cloud pricing | Metering is out of phase one. Needs a reporting channel and commercial agreement |

Recommendation: A. If the owners decide against it, D with a written plan for v5 is the fallback, and the
`plugin.spark-engine` terms must then say that the number of applications is not limited.

## 5. Work if A is accepted

| Where | Change | Ticket |
|---|---|---|
| `pentaho-kettle` `license` | Policy class, v4 codec field 6a, `license status` output, golden vectors. Role changes are done (CWDI-268) | CWDI-133 |
| `kettle-license-issuer` | Issue and verify the policy | CWDI-136 |
| Portal | A Spark application limit on a purchase of `plugin.spark-engine`, shown on the license page | CWDI-137 |
| Daemon | Read the policy from the license it holds, count requests, refuse or log, free the slot, show the count in the requests REST API | CWDI-270 and CWDI-272 |

Tests that the contract owners should require: round trip of the new field, rejection of each bad code and flag,
byte-for-byte equality of v1 to v3 and of a v4 payload with max 0 and the previous encoding rules, and a license with
a Spark limit that is refused by a reader that does not know the field.

## 6. Questions for the owners

1. Is a concurrency limit for a plugin acceptable in phase one, given that metered usage and floating plugin seats are
   out of scope? The argument for yes: it is a signed number like the instance policy, not a usage report.
2. Does the Spark limit sit in the core payload (field 6a) or must it be a separate signed policy block?
3. Should a trial carry a Spark limit? The portal catalog change (CWDI-269) marks all five Spark plugin IDs as trial
   eligible, so a trial grant needs a value. Suggestion: 1 application, soft.
4. How does the "highest accepted revision per machine" rule behave on a daemon that is replaced often (containers)?
   The daemon holds an unbound activation, so this is the same question as for cluster nodes in CWDI-133.

## 7. Next step

Send this proposal to the CWDI-133 owners and record the answer on CWDI-267: either "A, with changes" and the work
items above, or "D" and the v5 plan. Until then the daemon-side counting stories (CWDI-270, CWDI-272) stay blocked.
