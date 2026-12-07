# Cloud ETL Pipeline — AWS Glue, Athena, Tableau

## Overview
End-to-end data pipeline analyzing 471,167 airline flight records using AWS cloud services.

## Architecture
- **S3** — raw CSV storage and ETL output staging
- **AWS Glue (PySpark)** — 3-job ETL pipeline:
  - Job 1: Schema transformation, cancellation filtering
  - Job 2: Timezone offset calculation (new derived column)
  - Job 3: Deduplication, route analysis, correlation analysis, time-of-day bucketing
- **AWS Athena** — SQL queries for Christmas ORD departures, SFO→JFK stopover trips, and peak delay periods
- **Tableau** — Symbol map, bar chart, scatter plot with filters. [Destination Airline Coverage Map (Tableau Public)](https://public.tableau.com/app/profile/mohammad.mo./viz/DestinationAirlineCoverageMap/DestinationSizeMap)

## Key Results
- 71,870 duplicate records removed
- Highest departure delay correlation: `day`
- Peak delay period: `Night` (avg 50 min)
- Top route: SFO-LAX (1,333 flights)

## Files
- `job2-add-timezone-diff.py` — Glue job 2: adds `time_zone_difference` and updates the Data Catalog schema
- `job3-all-tasks.py` — Glue job 3: deduplication, top routes, delay correlations, time-of-day buckets
- `Flights-Visualization.twb` — Tableau workbook

Job 1 and the Athena SQL queries are not included. S3 bucket names are placeholders; the flight data is not included.
