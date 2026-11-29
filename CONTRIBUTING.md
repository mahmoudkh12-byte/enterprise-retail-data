# Contributing

## Branch naming
Use feat/<area>-<description>, fix/<area>-<description>, docs/<description>, or setup/<description>.

## Pull requests
- Do not push directly to main.
- Keep each pull request focused on one logical change.
- Explain the problem, approach, tests, and cost impact.
- Request review from the relevant workstream owner.
- Contract, architecture, and shared-library changes require review from Mahmoud.

## Code standards
- Python: follow PEP 8, use clear names, and add type hints where useful.
- SQL: use lowercase snake_case names and qualify schemas.
- Data: preserve source identifiers and document timestamps/time zones.
- Tests: cover positive, negative, and boundary cases.

## Security and cost
- Never commit secrets or sensitive source data.
- Use environment variables or approved secret management.
- Prefer small development workloads.
- Stop Spark sessions and paid SQL compute after validation.
- Check with the project lead before enabling resources that can materially affect the USD 100 budget.
