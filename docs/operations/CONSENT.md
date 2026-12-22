# Consent by purpose and channel

Consent is kept per customer and purpose, as `granted` or `withdrawn`, with every change in an
append-only history. No row means the customer was never asked, which is not consent.

A purpose can name a **channel** after a colon: `marketing:email`, `marketing:sms`,
`marketing:push`. The channel is part of the purpose, so:

- An audience whose purpose is `marketing:email` contains only people with an explicit grant for
  `marketing:email`. A grant for `marketing` alone does not count, so a person who agreed to
  marketing in general is not emailed until they agree to email.
- A segment filter can ask for a channel the same way: `{"consent": {"purpose": "marketing:email", "status": "granted"}}`.
- The change feed and the vector writer take the same purpose strings.
- **Withdrawing the general purpose withdraws every channel under it.** Withdrawing `marketing`
  also withdraws `marketing:email` and `marketing:sms` for that customer, each written to the
  history with the reason "withdrawn with marketing". Withdrawing one channel leaves the others.
- Granting `marketing` does not grant any channel.

Purposes are lower-case letters, digits and `_`, with at most one `:channel`, 40 characters in all.
Existing purposes are unchanged.
