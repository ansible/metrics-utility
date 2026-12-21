# Changelog

## 0.8.0dev

- Renewal Guidance: count lifecycle counters once per host metric, include deleted ephemeral hosts, distinguish observed rolling peaks from upper estimates, and support periods shorter than the ephemeral window (AAP-88193).
- fix CCSPv2 `merge_json_sets` / `combine_json_values` crash on nested dict facts (AAP-101848)
- remove django-ansible-base dependency
- remove unused `kubernetes` dependency
- `dashboard_jobs`: add `organization_name` and `organization_ansible_id`; the latter is the DAB organization UUID as text, or null if unresolved
- remove unused `setuptools` runtime dependency
- `unified_jobs_dashboard`: add `job_ids`; dashboard: add reconciliation query helpers and `job_ids_digest`, export `*_for_ids_query` helpers (AAP-103350)
- reports: preserve literal text and native scalar types in spreadsheet output
- CLI: drop compatibility with AAP releases before 2.7.20261111 (Controller 4.8.13), which provides the Controller-owned metrics utility PostgreSQL functions
- TODO


## 0.7.3

- `installed_collections`: change `name` to `collection`
- Segment: enable `sync_mode`, remove `use_bulk`


## 0.7.2

- new collectors: feature flags, task executions
- bump `config` collector version to 2.0
- add back `config_django` as a new collector (Django-based config collection)
- dev: add more `METRICS_UTILITY_DB_` env vars, warn if present in controller venv
- dev: collectors: unify date interpolation through `date_where`


## 0.7.1

- fix jobs anonymized rollup numeric column handling


## 0.7.0

- removed direct AWX dependencies from collectors module
- replaced AWX license functions with direct database queries
- added `metrics_utility.library` (collectors, dataframes, storage, instants)
- library.storage: Directory, S3, Segment, CRC, CRCMutual backends
- anonymized rollups, JSON rollups
- Segment analytics: chunked data transmission, metadata
- dashboard collectors
- collection-name filtering for tarballs
- dev: performance testing, mock data, CI updates


## 0.6.1

- vcpu collector - use prometheus
- gather: fix empty config.json when `job_host_summary` disabled
- dev: future optional collectors


## 0.6.0

- more validation for parameters / environment variables validation
- more tailored error messages for known exceptions, better --help
- deduplication: optional deduplication modes, adds `product_serial` & `machine_id` to hostnames-based dedup
- job host summary gather optimizations
- indirect node summary report tab
- vcpu workers collector
- dev: use mirror.gcr.io for dev containers; code cleanups; more MacOS X compatible scripts
- dev: tests set up awx environment by default; more tests
- dev: perf tests split up to make testing branches easier
- dev: remove pytz


## 0.4.1

- relax boto3 requirement so it builds with any version available


## 0.5.0

- add indirectly managed nodes support, sheets
- add scope (hosts across all inventories) support, sheets
- count only reachable hosts into ccsp
- add optional collector coverage sheet
- allow importing pglock from either awx or django-ansible-base (2.4/2.5 compatibility)
- perf: reduce need to load data only used by optional sheets
- handle missing `job_created` for older `job_host_summary` data
- basic param validation for --since, --until
- better error handling for missing data
- dev: added tests, mock data generator, scripts, docs, linters, workflows
- dev: standalone mode with just postgres; python 3.13
- dev: merge in insights-analytics-generator base lib


## 0.4.0

- Adding `RENEWAL_GUIDANCE` reports having host fact based dedup and detection of ephemeral hosts
- removing obsolete `host_metric` command
- adding organization usage details into CCSPv2 report
- adding job usage details into CCSPv2 report
- make CCSPv2 report generated sheets configurable, to be able to use it as a report for AAP historical usage
- allow arbitrary date range selection for the CCSPv2 report
- introducing S3 adapter for CCSP types of reports


## 0.3.0

- Adding CCSPv2 reports
- Both CCSP and CCSPv2 reports are getting extra sheets with additional usage stats
- Fix tar.extractall call on older python version missing a filter arg
- Fix return codes


## 0.2.0

- Take `ansible_host` and `ansible_connection` from host variables, use `ansible_host` instead
  of `host_name` if it's present for the CCSP(and other) reports


## 0.1.0

- change local storage schema from year={year}/month={month}/day={day} to /{year}/{month}/{day}


## 0.0.5

- adding proxy support for `gather_automation_controller_billing_data` command
- adding crc service account support for `gather_automation_controller_billing_data` command


## 0.0.4

- `gather_automation_controller_billing_data` command extension
  Adding ability to read AWS params required for provider billing.
- adding `METRICS_UTILITY_SHIP_TARGET="directory"`, so the billing data
  will be stored in a provided directory in daily partitions
- adding `build_report` command that can build .xlsx reports locally


## 0.0.3

- `gather_automation_controller_billing_data` command extension
  Adding ability to run without "since specified", collecting any
  gap automatically.


## 0.0.2

- `gather_automation_controller_billing_data` command


## 0.0.1

- `host_metric` command
