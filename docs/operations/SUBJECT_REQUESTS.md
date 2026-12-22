# Data subject requests

A person asks to see what is held about them (access) or to be erased (erasure). A request is
taken in, decided by a person, given a due date and finished with evidence. The customer id is
kept on a request only while it is open; finishing, rejecting or cancelling clears it and leaves
a hash.

| Step | Route | Role |
|---|---|---|
| Take in | `POST /v1/subject-requests` `{"kind": "access"\|"erasure", "customer": "...", "reason": "how it arrived", "due_days": 30}` | admin (erase) |
| List | `GET /v1/subject-requests` | audit |
| Decide | `POST /v1/subject-requests/{id}/decide` `{"approve": true\|false, "note": "..."}` | admin (approve) |
| Cancel | `POST /v1/subject-requests/{id}/cancel` | admin (erase) |
| Access file | `POST /v1/subject-requests/{id}/access-file` | admin (reveal personal data) |

- **Due date.** 30 days by default, 1 to 90 allowed. The list gives `days_left` and `overdue` for
  each open request and the totals `open` and `overdue`, so a late request is seen without
  opening it.
- **Second person.** Where `CDP_REQUIRE_SECOND_APPROVER` is on (the default when people sign in
  through OIDC), the person who took a request in cannot approve it. A rejection is always
  allowed.
- **One open request** per person and kind.
- **Access.** An approved access request builds one file: the profile with its values, consent
  and its history, identity (keys and links), source records, segments, audiences and up to 1000
  of the newest events. It is returned once. Only its SHA-256 is kept on the request, and the
  request then shows `done`. Keep the file with the checksum if you need to show what was handed
  over. The call is audited with the checksum.
- **Erasure.** Approving queues the existing scheduled erasure with a one-day wait, so the
  cancel path and the erasure log apply as they do for any scheduled erasure. Cancelling the
  request cancels the queued erasure; one that has already run cannot be called back. The list
  shows the queued erasure's state as `erasure_state`.

What this does not do yet: it does not check the identity of the person asking (a reviewer does,
and says so in the note), and it does not find a person across workspaces.

## Console

The Requests page (Data Management, admin) shows the open and overdue counts, a form to take in a
request, and the list with each request's state, days left (or days overdue), the customer's hash
and, once finished, the first characters of the evidence checksum. Approve, reject and cancel are
buttons on the row. "Build access file" shows the file's checksum and a download link once; leave
the page and the file is gone, so download it first.
