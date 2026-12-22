# The tracking plan

The tracking plan lists the events the business expects and the fields each must carry. It is
checked when events arrive, in any way they arrive (the events API, a stream, a source).

| Step | Route | Role |
|---|---|---|
| See mode, plan and counts | `GET /v1/tracking-plan` | any signed-in role |
| Plan an event | `PUT /v1/tracking-plan/events/{event}` `{"required": ["total", "currency"]}` | engineer |
| Remove an event | `POST /v1/tracking-plan/events/{event}/remove` | engineer |
| Set the mode | `PUT /v1/tracking-plan/mode` `{"mode": "off"\|"warn"\|"enforce"}` | engineer |

- **off** (the default) checks nothing.
- **warn** stores every event and counts what breaks the plan.
- **enforce** refuses a batch that breaks the plan, with one line per offending event
  (`events[1] order: missing:total, missing:currency (tracking plan)`), and counts the break.
  The batch is refused whole, as for any other invalid event, so a sender fixes it and retries.
- A break is `unplanned` (the event type is not in the plan) or `missing:<field>` (a required
  property is absent or null). A plan with no events plans nothing, so nothing is unplanned.
- The counts (`seen`, `refused`, first and last time) are kept per event type and problem and hold
  names only, never a value.

What it does not do yet: check the type of a field, check fields that are not required, or
suggest a plan from the events already seen.
