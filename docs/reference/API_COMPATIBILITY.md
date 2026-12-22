# API compatibility

The REST API is versioned in its path (`/v1`). Within v1:

- **A route that has shipped is not removed or renamed.** `docs/reference/api-v1-routes.txt`
  lists every route; a test (`apps/pipeline-cli/tests/api_compat.rs`) fails the build if one
  disappears.
- **New routes are added freely.** The same test fails until the new route is recorded in the
  file, so each addition is a visible line in the change. Record it with
  `CDP_WRITE_ROUTES=1 cargo test -p pipeline-cli --test api_compat`.
- **Responses may gain fields.** Clients must ignore fields they do not know.
- **Required fields in a request are not added** to a route that has shipped; new input is optional.
- **A breaking change is a new version** (`/v2`) served beside v1 for a stated period.

What the test checks is the route table (method and path). It does not compare request and
response shapes; those promises are kept by review, and a shape check against a recorded
schema is a later improvement.
