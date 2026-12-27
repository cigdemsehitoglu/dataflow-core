# DataFlow Core 0.1.1 Patch

## Changes
- Detect unique-key collisions across the complete input before row-level validation.
- Quarantine every record in a duplicated business-key group.
- Report duplicate_rows as the number of affected input rows.
- Include duplicate_rows in pipeline run results.
- Bump the package version to 0.1.1 and the sample pipeline version to 1.0.1.
- Update unit and integration tests.

## Apply
Extract this archive into the existing DataFlow-Core project root and overwrite the listed files.
Then reinstall the editable package and run the test suite.
