# INC-001 — CSV Parsing Failure

## Incident Details

- Ticket: DE-005
- Incident ID: INC-001
- Incident date: 23 December 2026
- Environment: Development
- Affected dataset: Reviews
- Component: PySpark CSV Reader
- Status: Fix verified; regression verification pending

## Error

MALFORMED_CSV_RECORD

Spark profiling job failed during the df.count() operation in FAILFAST mode.

## Root Cause

The source CSV uses doubled double quotes to escape quotation marks inside review comments. Spark's default escape configuration was incompatible with this format.

## Business Impact

- Six datasets completed processing.
- Reviews dataset failed.
- Geolocation and category translation were not processed during the failed run.

## Resolution

Updated config/sources.yaml:

```yaml
quote: '"'
escape: '"'
multiLine: true
mode: FAILFAST
```

## Validation Results

- Reviews record count: 99,224
- Total columns: 7
- Duplicate records: 0
- Embedded quotation marks preserved.
- Previously failing record successfully parsed.
- FAILFAST mode retained.

## Preventive Actions

- Explicitly configure CSV parsing options.
- Add regression tests for embedded quotes.
- Test multiline CSV records.
- Validate source record counts.
- Implement dataset-level execution tracking and restart capability.

## Pending Verification

- Verify all nine profiling reports from the latest execution.
- Complete automated regression tests.
- Close incident after successful verification.