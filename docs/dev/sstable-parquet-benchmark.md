# Parquet sstables compared with `mt` and dictionary compression

This document compares sstables whose Data file is a Parquet file (version
`mu_parquet`, see `sstable-parquet-format.md`) with `mt` sstables
compressed by `ZstdWithDictsCompressor` with a trained dictionary (see
`sstable-compression-dicts.md`). It uses nine public datasets. It measures
the on-disk size, the cost of writing an sstable, and the cost of five kinds
of reads.

Terms used throughout:

- `mt_zstd_dict` is the baseline: an `mt` sstable compressed by
  `ZstdWithDictsCompressor`, with a dictionary trained on the same data.
- `mu_parquet_zstd` is the Parquet sstable. Its pages are compressed by ZSTD without
  a dictionary.
- `mt_zstd` is an `mt` sstable compressed by `ZstdCompressor`, without a
  dictionary. It is shown for context only.
- A *ratio* is the value of `mu_parquet_zstd` divided by the value of
  `mt_zstd_dict`. A ratio below 1 favours Parquet.
- *CPU* is the CPU time of the reactor thread, user and system time together.
- A *leaf* is a column of the Parquet file. Each CQL column that has a value
  somewhere in the file is one leaf. Each Parquet file here also has two
  metadata leaves, `_scylla_kind` and `_scylla_ts`.
- A *point query* is a query of the partition, slice or row benchmark
  (section 3).

The results were measured with a release build without profile-guided
optimization, of the commit "test: add golden Parquet sstables", the last commit of the series that adds Parquet
sstables. Section 2 describes the setup.

## 1. Summary

Ratios of medians, `mu_parquet_zstd` / `mt_zstd_dict`:

| Dataset | Size | Write CPU | Write CPU, net | Full scan CPU | Partition CPU | Slice CPU | Row CPU | Row bytes read | Row I/O ops |
|---|---|---|---|---|---|---|---|---|---|
| drive_stats | 0.71 | 1.08 | 1.11 | 0.89 | 1.15 | 3.28 | 22.33 | 28.54 | 26.78 |
| ghcn_daily | 0.47 | 1.03 | 1.05 | 0.92 | 4.35 | 5.93 | 6.69 | 8.89 | 8.54 |
| fhvhv_trips | 0.61 | 1.17 | 1.25 | 0.78 | 0.87 | 1.96 | 4.50 | 6.52 | 20.92 |
| github_events | 0.66 | 0.71 | 0.67 | 0.59 | 6.24 | 3.42 | 5.39 | 7.63 | 5.11 |
| reviews | 0.86 | 0.85 | 0.81 | 0.76 | 6.72 | 2.78 | 4.18 | 4.06 | 7.53 |
| trades | 0.57 | 1.04 | 1.06 | 0.83 | 0.83 | 2.26 | 3.05 | 2.16 | 6.01 |
| pageviews | 0.76 | 0.95 | 0.91 | 1.03 | 5.97 | 5.88 | 5.92 | 7.89 | 3.49 |
| price_paid | 0.85 | 1.10 | 1.16 | 0.90 | 12.31 | 12.14 | 12.24 | 14.99 | 9.76 |
| isd_lite | 0.29 | 1.08 | 1.12 | 0.84 | 0.89 | 2.17 | 2.68 | 2.64 | 10.81 |

"Write CPU, net" subtracts the cost of scanning the source memtable from
both writes (section 5.2). "Row bytes read" and "Row I/O ops" are the bytes
read and the read requests of single-row queries.

The data supports these conclusions:

- Parquet sstables are smaller on every dataset. They take 0.29 to 0.86 of
  the size of `mt` with a trained dictionary. The gain is largest for
  numeric rows (isd_lite, ghcn_daily, trades) and smallest for rows
  dominated by text (reviews, price_paid).
- Writing costs about the same CPU. Net of the source scan, Parquet costs
  0.67 to 1.25 of `mt_zstd_dict`. It is cheaper on the three datasets
  dominated by text (github_events, reviews, pageviews), and 5% to 25%
  dearer on the other six, most of all on the medium-width rows of
  fhvhv_trips and price_paid.
- A full scan costs less CPU: 0.59 to 1.03 of `mt_zstd_dict`. It reads
  0.30 to 0.86 of the bytes, and issues fewer read requests in the same
  proportion.
- Point queries are much more expensive with Parquet. A single-row read
  costs 2.7 to 22 times the CPU, reads 2.2 to 29 times the bytes, and
  issues 3.5 to 27 times the read requests. Reading a whole partition costs
  about the same when partitions hold thousands of rows (0.83 to 1.15 on
  trades, fhvhv_trips, isd_lite and drive_stats), and 4.4 to 12 times more
  when they hold a few rows.
- The cause is the columnar layout. A point query reads and decodes one
  whole page of every leaf, key and metadata leaves included. `mt` reads one
  compressed block. The cost grows with the number of leaves (section 6.3).
- The dictionary helps `mt` most on github_events, drive_stats and
  price_paid, where `mt_zstd` is 1.4 to 1.8 times larger than
  `mt_zstd_dict`. Even there, Parquet without a dictionary is smaller. On
  isd_lite, the dictionary makes `mt` 3% larger (section 6.2).

## 2. Setup

| Item | Value |
|---|---|
| Commit | "test: add golden Parquet sstables" (branch `parquet`). The tool and the scripts are those of that commit. |
| Build | `build/release/scylla`, release mode: `-O3` and ThinLTO, without profile-guided optimization (`configure.py --use-profile ""`, section 7). |
| CPU | Intel Core i9-14900K: 24 cores (8 performance cores with two threads each, 16 efficiency cores), 32 threads, up to 6.0 GHz, 36 MiB L3 cache. The container saw 30 of the 32 threads. Seastar pins the reactor thread to one CPU. Whether it was a performance or an efficiency core was not recorded. |
| Memory | 64 GiB (65,535,584 kB). |
| Storage | NVMe SSD, Kingston SKC3000D2048G, behind LUKS encryption (dm-crypt). |
| File system | btrfs, mounted with `compress-force=zstd:3`. The kernel compresses every file transparently. |
| Kernel | Linux 7.3.8. Seastar used the io_uring reactor backend. |
| Scylla options | One shard (`-c1`). Memory per dataset: 8 bytes per byte of input, plus 4 GiB, between 4 and 40 GiB (`run_dataset.sh`). `--idle-poll-time-us 0 --poll-aio 0`, so the reactor sleeps when it is idle and its CPU time measures work. |
| Load | The datasets ran one after the other, from 23:22 to 23:37 on 2026-12-20. No build or other benchmark ran in the container at the same time. Load from outside the container was not recorded. |

## 3. Method

The tool is `scylla perf-sstable-datasets` (`test/perf/perf_sstable_datasets.cc`).
`test/perf/sstable_datasets/run_dataset.sh` runs it on one dataset. For each
dataset, it does the following on one shard:

1. It loads `data.jsonl` into one memtable. Each line is one row, inserted as
   by `INSERT ... JSON`. Each row gets a row marker. All cells of a row have
   the same write timestamp: a fixed base plus the line number. This models
   rows inserted in file order. There are no TTLs and no tombstones.
2. It scans the memtable once to collect the keys and a content digest.
3. It scans the memtable three more times and measures each scan. This is
   the *source* cost. Every write below reads the same memtable, so the
   source cost is part of every write cost.
4. It writes the memtable to `mt_zstd` three times and keeps the last
   sstable.
5. It trains a dictionary as production does
   (`replica::database::sample_data_files()` and
   `dictionary_service::train_dict()`): 4096 samples of 4096 bytes each,
   taken from the uncompressed Data file of `mt_zstd` at aligned offsets,
   chosen uniformly with replacement. `zdict_train()` builds a dictionary of
   at most 110 KiB from them. The tool makes it the recommended dictionary of
   the table.
6. It writes the memtable to `mt_zstd_dict` and then to `mu_parquet_zstd`, three
   times each.
7. It reads the head of `CompressionInfo.db` of both `mt` sstables. It checks
   that `mt_zstd_dict` holds exactly the trained dictionary and that
   `mt_zstd` holds none. It records the size of every component file.
8. It checks correctness. A full scan of every sstable must give the
   memtable's digest, partition count and row count. Each read benchmark
   must give the same digest in all three configurations.
9. It runs the read benchmarks three times. Each run takes the benchmarks in
   turn, and for each benchmark the three configurations in turn.

The configurations use the defaults of a table that sets only the compressor
class:

| Parameter | Value |
|---|---|
| `mt` chunk length | 4096 bytes |
| ZSTD level | 3 (both formats) |
| Dictionary | 4096 samples of 4096 bytes, at most 110 KiB (112,640 bytes); trained on the dataset itself |
| Parquet row group target | 1 MiB (`parquet_row_group_size_in_kb`); the memory budget of 5% of the shard's memory was larger in every run |
| Parquet streamed row group limit | 2 MiB (`parquet_max_streamed_row_group_size_in_kb`) |
| Parquet page set size | 128 KiB (`parquet_page_set_size_in_kb`) |
| Parquet minimum page size | 8 KiB of raw values (`parquet_min_page_size_in_kb`) |
| Parquet dictionary page limit | 4 KiB (`parquet_dictionary_page_size_limit_in_kb`) |
| Parquet compression codec | ZSTD at level 3, with a 128 KiB window, without a dictionary |

The `mt` index is the trie index (`Partitions.db`, `Rows.db`) with a row
index block every 64 KiB of uncompressed data (`column_index_size_in_kb`).
The `mu_parquet` sstable uses the same trie index, with the page footers and
key encoding of `mu`. Its row index blocks end at page
set boundaries.

The read benchmarks:

| Benchmark | What one query reads |
|---|---|
| Open | Opening the sstable (`sstable::load()`), as a node opens it. Measured before each read benchmark, so 12 times per configuration. |
| Full scan | `make_full_scan_reader()` over the whole sstable. One query per run. |
| Partition | A whole partition, chosen uniformly among the partitions. |
| Slice | A clustering range of min(100, max(1, rows / 10)) consecutive rows of one partition. The partition is chosen with probability proportional to its rows. |
| Row | One row by its full primary key, chosen uniformly among the rows. |

Partition, slice and row each run 1000 queries, the same queries in every
configuration and run (seed 1). Each query uses its own reader.

What is cold and what is warm:

- Each (run, benchmark, configuration) opens the sstable anew. So the
  sstable's own caches start empty: the cached pages of `Partitions.db` and
  `Rows.db`, and for `mu_parquet`, the cache of OffsetIndexes and dictionary
  pages.
- Within the 1000 queries of a benchmark, these caches warm up. The first
  queries read index pages and OffsetIndexes. Later queries find most of
  them in the cache.
- No configuration caches Data file contents between queries. There is no
  row cache.
- The operating system's page cache is not dropped. The I/O counts below
  are requests that Seastar issued, not requests that reached the device.

Measures:

- *CPU* is `CLOCK_THREAD_CPUTIME_ID` of the reactor thread. It includes
  system time spent in that thread, for example for I/O submission.
- *Instructions* are user-mode instructions retired by the reactor thread
  (a perf event). They exclude kernel work.
- *Read bytes* and *read ops* are Seastar's counters of reads issued
  (`aio_read_bytes`, `aio_reads`). A read covers whole 4 KiB blocks. Writes
  are counted the same way.
- *Wall* is elapsed time. It depends on the file system and the page cache
  (section 7), so the analysis does not use it.
- Each value is the median of three runs (open: of 12).
- Per-query values divide the median by 1000.

## 4. Datasets

Each dataset is a subset of a public source of about 400 MB of JSON lines.
`test/perf/sstable_datasets/conv_<name>.py` converts it. The subsets:

| Dataset | Subset | Workload shape |
|---|---|---|
| drive_stats | Backblaze Drive Stats, Q1 2024. Whole days from 2024-01-01, of the vaults whose crc32(vault_id) falls in a fixed 40% subset. | Wide, sparse rows: daily SMART snapshots of disk drives. A partition is (day, cluster, vault), with about 1200 drives sorted by pod, slot and serial number. |
| ghcn_daily | NOAA GHCN-Daily, 2023 file. The first lines, which cover all stations for the first days of 2023. | Narrow numeric time series. A partition is a weather station, clustered by (date, element). |
| fhvhv_trips | NYC TLC high-volume for-hire vehicle trips, January 2024. The first row group of the source file. | Medium-width numeric rows. A partition is (pickup zone, pickup day), clustered by pickup time. |
| github_events | GH Archive, the hour 2024-01-15 15:00 UTC. All events of the hour. | Semi-structured events with a large JSON text payload. A partition is a repository, usually with one event. |
| reviews | Amazon Reviews 2023, Software category. A prefix of the file. | Text-heavy rows. A partition is a product, clustered newest first. Partition sizes are skewed. |
| trades | Binance spot BTCUSDT trades, 2024-01-15 and 2024-01-16. Whole hours from the start. | Narrow fixed-width numbers. A partition is (symbol, hour), with tens of thousands of rows clustered by an increasing trade id. |
| pageviews | Wikimedia pageviews, 2024-01-15, hours 15 to 18 UTC. The (domain, title) pairs whose crc32 falls in a fixed 11.5% subset. | One int per row behind a long text partition key. One to four rows per partition, one per hour. |
| price_paid | HM Land Registry Price Paid Data, 2023 and the start of 2022. Rows with an empty postcode are dropped. | Address-like text columns with low-cardinality codes. A partition is a postcode, clustered by date and transaction uuid. |
| isd_lite | NOAA ISD-Lite, 2023, US stations only. The candidates are the first 600 stations with country `US` in `isd-history.csv` whose period of record covers 2023, in the order of crc32(station_id). Whole stations with at least 8,322 hourly rows (95% of the year) are kept, in that order, until the size target is reached. | Numeric hourly time series. A partition is a weather station, with 8,327 to 8,760 rows clustered by observation hour. Eight int columns. |

The sources and their licences, as `meta.json` records them:

| Dataset | Source | Licence (as recorded by the converter) |
|---|---|---|
| drive_stats | https://f001.backblazeb2.com/file/Backblaze-Hard-Drive-Data/data_Q1_2024.zip | Backblaze Drive Stats: free to use with attribution to Backblaze; may not be sold (https://www.backblaze.com/cloud-storage/resources/hard-drive-test-data) |
| ghcn_daily | https://www.ncei.noaa.gov/pub/data/ghcn/daily/by_year/2023.csv.gz<br>https://noaa-ghcn-pds.s3.amazonaws.com/csv.gz/by_year/2023.csv.gz (mirror) | NOAA public data, no restrictions (U.S. Government work; cite GHCN-Daily, Menne et al.) |
| fhvhv_trips | https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2024-01.parquet | NYC TLC trip record data, NYC Open Data terms of use (public, no restrictions) |
| github_events | https://data.gharchive.org/2024-01-15-15.json.gz | GH Archive metadata: CC0-like public data (gharchive.org); event contents subject to GitHub terms |
| reviews | https://mcauleylab.ucsd.edu/public_datasets/data/amazon_2023/raw/review_categories/Software.jsonl.gz | Amazon Reviews 2023 (McAuley Lab, UCSD): research use; no explicit open licence |
| trades | https://data.binance.vision/data/spot/daily/trades/BTCUSDT/BTCUSDT-trades-2024-01-15.zip<br>https://data.binance.vision/data/spot/daily/trades/BTCUSDT/BTCUSDT-trades-2024-01-16.zip | Binance public market data (data.binance.vision); terms of use, no explicit open licence |
| pageviews | https://dumps.wikimedia.org/other/pageviews/2024/2024-01/pageviews-20240115-150000.gz<br>https://dumps.wikimedia.org/other/pageviews/2024/2024-01/pageviews-20240115-160000.gz<br>https://dumps.wikimedia.org/other/pageviews/2024/2024-01/pageviews-20240115-170000.gz<br>https://dumps.wikimedia.org/other/pageviews/2024/2024-01/pageviews-20240115-180000.gz | Wikimedia pageviews: CC0 1.0 |
| price_paid | https://price-paid-data.publicdata.landregistry.gov.uk/pp-2023.csv<br>https://price-paid-data.publicdata.landregistry.gov.uk/pp-2022.csv | Open Government Licence v3.0 (contains HM Land Registry data, Crown copyright) |
| isd_lite | https://noaa-isd-pds.s3.amazonaws.com/isd-history.csv<br>https://noaa-isd-pds.s3.amazonaws.com/isd-lite/data/2023/<station_id>-2023.gz | NOAA open data (NODD): open to the public, attribution requested, no implied endorsement (registry.opendata.aws/noaa-isd); cite NOAA NCEI (2001), Global Surface Hourly. US stations only: the non-US data in ISD are subject to WMO Resolution 40. |

Note: the GH Archive entry describes the archive's own data. GH Archive
publishes no explicit licence.

Notes on isd_lite:

- The NCEI paths `https://www.ncei.noaa.gov/pub/data/noaa/isd-lite/...`
  now redirect to the NOAA bucket `noaa-isd-pds` on Amazon S3. The
  converter uses the bucket directly. The format is described in
  `isd-lite/isd-lite-format.txt` in that bucket.
- The licence entry combines two sources. The AWS Open Data Registry entry
  for ISD gives the NOAA Open Data Dissemination terms: the data "are open
  to the public and can be used as desired", with attribution requested. The
  bucket's `readme.txt` states that the non-US data in ISD are subject to
  WMO Resolution 40 and cannot be redistributed. So the subset uses US
  stations only. Neither source uses the term "public domain".
- The values keep the integer encoding of ISD-Lite. Air temperature and dew
  point are tenths of a degree Celsius. Sea level pressure is tenths of a
  hectopascal. Wind speed is tenths of a metre per second. Precipitation
  over 1 and 6 hours is tenths of a millimetre, and -1 means a trace. Wind
  direction is in degrees, with 0 for calm. Sky condition is a code from 0
  to 19. The missing value -9999 becomes an absent cell. Observation hours
  are UTC.
- The cells per row vary. Air temperature is present in 98% of the rows,
  sea level pressure in 61%, sky condition in 50%, 1-hour precipitation in
  50% and 6-hour precipitation in 2%.

The sizes of the datasets. "Input JSONL" is the size of `data.jsonl`. "mt
uncompressed Data" is the uncompressed length of the `mt` Data file. The
publishers of ghcn_daily and price_paid revise their files, so a new
download can give slightly different subsets.

| Dataset | Rows | Partitions | Rows per partition, median | Rows per partition, max | Input JSONL (MiB) | Input bytes per row | Cells | mt uncompressed Data (MiB) |
|---|---|---|---|---|---|---|---|---|
| drive_stats | 357,273 | 321 | 1,220 | 1,220 | 420.2 | 1,233 | 17,743,539 | 152.0 |
| ghcn_daily | 3,892,770 | 38,071 | 71 | 823 | 381.5 | 103 | 10,010,934 | 110.9 |
| fhvhv_trips | 632,741 | 258 | 1,867 | 14,528 | 381.5 | 632 | 13,527,292 | 109.4 |
| github_events | 108,565 | 42,319 | 1 | 1,275 | 381.5 | 3,684 | 680,104 | 345.2 |
| reviews | 1,019,230 | 54,825 | 2 | 9,548 | 381.5 | 392 | 7,134,610 | 238.1 |
| trades | 1,857,521 | 28 | 51,073 | 302,218 | 390.9 | 221 | 11,145,126 | 97.4 |
| pageviews | 3,788,176 | 2,189,198 | 1 | 4 | 375.0 | 104 | 3,788,176 | 170.9 |
| price_paid | 1,212,230 | 605,360 | 1 | 259 | 381.5 | 330 | 13,941,106 | 150.6 |
| isd_lite | 2,477,725 | 286 | 8,699 | 8,760 | 381.7 | 162 | 13,079,712 | 100.6 |

The CQL schemas follow. The tool replaces the compression options.

`drive_stats`:

```cql
CREATE TABLE bench.drive_stats (
  date date,
  cluster_id int,
  vault_id int,
  pod_id int,
  pod_slot_num int,
  serial_number text,
  model text,
  capacity_bytes bigint,
  failure boolean,
  datacenter text,
  is_legacy_format boolean,
  -- 182 SMART columns: smart_<N>_normalized int and smart_<N>_raw bigint
  -- for the 91 attributes N = 1, 2, 3, 4, 5, 7, 8, 9, 10, 11, 12, 13, 15, 16, 17, 18, 22, 23, 24, 27, 71, 82, 90, 160, 161, 163, 164, 165, 166, 167, 168, 169, 170, 171, 172, 173, 174, 175, 176, 177, 178, 179, 180, 181, 182, 183, 184, 187, 188, 189, 190, 191, 192, 193, 194, 195, 196, 197, 198, 199, 200, 201, 202, 206, 210, 218, 220, 222, 223, 224, 225, 226, 230, 231, 232, 233, 234, 235, 240, 241, 242, 244, 245, 246, 247, 248, 250, 251, 252, 254, 255.
  PRIMARY KEY ((date, cluster_id, vault_id), pod_id, pod_slot_num, serial_number)
);
```

`ghcn_daily`:

```cql
CREATE TABLE bench.ghcn_daily (
  station_id text,
  obs_date date,
  element text,
  value int,
  mflag text,
  qflag text,
  sflag text,
  obs_time text,
  PRIMARY KEY ((station_id), obs_date, element)
);
```

`fhvhv_trips`:

```cql
CREATE TABLE bench.fhvhv_trips (
  pu_location_id int,
  pickup_date date,
  pickup_datetime timestamp,
  seq bigint,
  hvfhs_license_num text,
  dispatching_base_num text,
  originating_base_num text,
  request_datetime timestamp,
  on_scene_datetime timestamp,
  dropoff_datetime timestamp,
  do_location_id int,
  trip_miles double,
  trip_time bigint,
  base_passenger_fare double,
  tolls double,
  bcf double,
  sales_tax double,
  congestion_surcharge double,
  airport_fee double,
  tips double,
  driver_pay double,
  shared_request_flag text,
  shared_match_flag text,
  access_a_ride_flag text,
  wav_request_flag text,
  wav_match_flag text,
  PRIMARY KEY ((pu_location_id, pickup_date), pickup_datetime, seq)
);
```

`github_events`:

```cql
CREATE TABLE bench.github_events (
  repo_id bigint,
  created_at timestamp,
  event_id bigint,
  event_type text,
  repo_name text,
  actor_id bigint,
  actor_login text,
  org_login text,
  is_public boolean,
  payload text,
  PRIMARY KEY ((repo_id), created_at, event_id)
);
```

`reviews`:

```cql
CREATE TABLE bench.reviews (
  parent_asin text,
  review_time timestamp,
  user_id text,
  asin text,
  rating float,
  title text,
  body text,
  images_json text,
  helpful_vote int,
  verified_purchase boolean,
  PRIMARY KEY ((parent_asin), review_time, user_id)
) WITH CLUSTERING ORDER BY (review_time DESC, user_id ASC);
```

`trades`:

```cql
CREATE TABLE bench.trades (
  symbol text,
  hour_bucket timestamp,
  trade_id bigint,
  price double,
  qty double,
  quote_qty double,
  trade_time timestamp,
  is_buyer_maker boolean,
  is_best_match boolean,
  PRIMARY KEY ((symbol, hour_bucket), trade_id)
);
```

`pageviews`:

```cql
CREATE TABLE bench.pageviews (
  domain_code text,
  page_title text,
  hour timestamp,
  views int,
  PRIMARY KEY ((domain_code, page_title), hour)
);
```

`price_paid`:

```cql
CREATE TABLE bench.price_paid (
  postcode text,
  transfer_date date,
  transaction_id uuid,
  price bigint,
  property_type text,
  old_new text,
  duration text,
  paon text,
  saon text,
  street text,
  locality text,
  town text,
  district text,
  county text,
  ppd_category text,
  record_status text,
  PRIMARY KEY ((postcode), transfer_date, transaction_id)
);
```

`isd_lite`:

```cql
CREATE TABLE bench.isd_lite (
  station_id text,
  obs_time timestamp,
  air_temp int,
  dew_point int,
  sea_level_pressure int,
  wind_direction int,
  wind_speed int,
  sky_condition int,
  precip_1h int,
  precip_6h int,
  PRIMARY KEY ((station_id), obs_time)
);
```

## 5. Results

All values are medians of three runs. All tables come from
`results_tables.py` (section 8).

### 5.1 Size

"Index" is `Partitions.db` and `Rows.db`. "Other" is `Statistics.db`,
`Scylla.db`, `TOC.txt` and `Digest.crc32`. `CompressionInfo.db` of
`mt_zstd_dict` holds the dictionary, 112,697 bytes with its framing. A
Parquet sstable has no `CompressionInfo.db`. Its Data file holds its own
page offsets.

| Dataset | Config | Total (MiB) | Data.db (MiB) | Index (KiB) | Filter (KiB) | CompressionInfo (KiB) | Other (KiB) | Total / mt uncompressed | Total / input | Total / mt_zstd_dict |
|---|---|---|---|---|---|---|---|---|---|---|
| drive_stats | mt_zstd | 21.67 | 21.30 | 54 | 0 | 304 | 28 | 0.143 | 0.052 | 1.39 |
| drive_stats | mt_zstd_dict | 15.63 | 15.14 | 54 | 0 | 414 | 28 | 0.103 | 0.037 | 1.00 |
| drive_stats | mu_parquet_zstd | 11.12 | 11.06 | 32 | 0 | 0 | 28 | 0.073 | 0.026 | 0.71 |
| ghcn_daily | mt_zstd | 30.39 | 29.77 | 366 | 46 | 222 | 6 | 0.274 | 0.080 | 1.05 |
| ghcn_daily | mt_zstd_dict | 29.08 | 28.34 | 366 | 46 | 332 | 6 | 0.262 | 0.076 | 1.00 |
| ghcn_daily | mu_parquet_zstd | 13.60 | 13.19 | 376 | 46 | 0 | 6 | 0.123 | 0.036 | 0.47 |
| fhvhv_trips | mt_zstd | 40.05 | 39.80 | 27 | 0 | 219 | 8 | 0.366 | 0.105 | 1.25 |
| fhvhv_trips | mt_zstd_dict | 32.00 | 31.65 | 27 | 0 | 329 | 8 | 0.292 | 0.084 | 1.00 |
| fhvhv_trips | mu_parquet_zstd | 19.59 | 19.56 | 20 | 0 | 0 | 8 | 0.179 | 0.051 | 0.61 |
| github_events | mt_zstd | 98.76 | 97.51 | 533 | 52 | 690 | 6 | 0.286 | 0.259 | 1.81 |
| github_events | mt_zstd_dict | 54.60 | 53.25 | 533 | 52 | 801 | 6 | 0.158 | 0.143 | 1.00 |
| github_events | mu_parquet_zstd | 36.09 | 35.62 | 420 | 52 | 0 | 6 | 0.105 | 0.095 | 0.66 |
| reviews | mt_zstd | 138.11 | 137.04 | 546 | 67 | 476 | 6 | 0.580 | 0.362 | 1.25 |
| reviews | mt_zstd_dict | 110.16 | 108.98 | 546 | 67 | 586 | 6 | 0.463 | 0.289 | 1.00 |
| reviews | mu_parquet_zstd | 94.72 | 94.10 | 568 | 67 | 0 | 6 | 0.398 | 0.248 | 0.86 |
| trades | mt_zstd | 34.24 | 34.03 | 15 | 0 | 195 | 6 | 0.352 | 0.088 | 1.04 |
| trades | mt_zstd_dict | 33.05 | 32.73 | 15 | 0 | 305 | 6 | 0.339 | 0.085 | 1.00 |
| trades | mu_parquet_zstd | 18.68 | 18.66 | 12 | 0 | 0 | 6 | 0.192 | 0.048 | 0.57 |
| pageviews | mt_zstd | 107.96 | 87.21 | 18,223 | 2,672 | 342 | 6 | 0.632 | 0.288 | 1.16 |
| pageviews | mt_zstd_dict | 92.68 | 71.83 | 18,223 | 2,672 | 452 | 6 | 0.542 | 0.247 | 1.00 |
| pageviews | mu_parquet_zstd | 70.73 | 52.47 | 16,020 | 2,672 | 0 | 6 | 0.414 | 0.189 | 0.76 |
| price_paid | mt_zstd | 70.59 | 64.61 | 5,077 | 739 | 301 | 7 | 0.469 | 0.185 | 1.37 |
| price_paid | mt_zstd_dict | 51.52 | 45.43 | 5,077 | 739 | 411 | 7 | 0.342 | 0.135 | 1.00 |
| price_paid | mu_parquet_zstd | 43.91 | 38.76 | 4,528 | 739 | 0 | 7 | 0.292 | 0.115 | 0.85 |
| isd_lite | mt_zstd | 30.30 | 30.07 | 27 | 0 | 201 | 6 | 0.301 | 0.079 | 0.97 |
| isd_lite | mt_zstd_dict | 31.32 | 30.98 | 27 | 0 | 311 | 6 | 0.311 | 0.082 | 1.00 |
| isd_lite | mu_parquet_zstd | 9.24 | 9.21 | 24 | 0 | 0 | 6 | 0.092 | 0.024 | 0.29 |

The dictionaries. Every `mt_zstd_dict` sstable holds exactly the trained
dictionary, as the tool checks.

| Dataset | Dictionary (B) | Samples | Sample size (B) | Chunks in mt_zstd Data | Samples / chunks | Same dictionary in mt_zstd_dict | CompressionInfo.db growth (B) |
|---|---|---|---|---|---|---|---|
| drive_stats | 112,640 | 4,096 | 4,096 | 38,924 | 0.11 | yes | 112,697 |
| ghcn_daily | 112,640 | 4,096 | 4,096 | 28,389 | 0.14 | yes | 112,697 |
| fhvhv_trips | 112,640 | 4,096 | 4,096 | 28,010 | 0.15 | yes | 112,697 |
| github_events | 112,640 | 4,096 | 4,096 | 88,371 | 0.05 | yes | 112,697 |
| reviews | 112,640 | 4,096 | 4,096 | 60,960 | 0.07 | yes | 112,697 |
| trades | 112,640 | 4,096 | 4,096 | 24,938 | 0.16 | yes | 112,697 |
| pageviews | 112,640 | 4,096 | 4,096 | 43,748 | 0.09 | yes | 112,697 |
| price_paid | 112,640 | 4,096 | 4,096 | 38,554 | 0.11 | yes | 112,697 |
| isd_lite | 112,640 | 4,096 | 4,096 | 25,749 | 0.16 | yes | 112,697 |

### 5.2 Write

One write of the whole memtable to one sstable. "Source scan" is the cost of
reading the memtable alone, which every write includes. "Net" subtracts it.

| Dataset | Config | Wall (s) | CPU (s) | CPU net (s) | CPU net per row (ns) | Instructions (G) | Instructions net (G) | Written (MiB) | Write ops | CPU / dict | CPU net / dict |
|---|---|---|---|---|---|---|---|---|---|---|---|
| drive_stats | mt_zstd | 1.61 | 1.51 | 1.13 | 3,153 | 29.4 | 23.9 | 21.7 | 182 | 1.09 | 1.13 |
| drive_stats | mt_zstd_dict | 1.46 | 1.38 | 1.00 | 2,791 | 27.5 | 22.0 | 15.7 | 134 | 1.00 | 1.00 |
| drive_stats | mu_parquet_zstd | 1.55 | 1.49 | 1.10 | 3,091 | 24.4 | 18.9 | 11.1 | 97 | 1.08 | 1.11 |
| drive_stats | source scan | 0.40 | 0.38 |  |  | 5.5 |  |  |  |  |  |
| ghcn_daily | mt_zstd | 1.95 | 1.91 | 1.17 | 301 | 32.6 | 22.6 | 31.0 | 268 | 1.02 | 1.03 |
| ghcn_daily | mt_zstd_dict | 1.93 | 1.88 | 1.14 | 293 | 31.5 | 21.6 | 29.7 | 257 | 1.00 | 1.00 |
| ghcn_daily | mu_parquet_zstd | 1.97 | 1.93 | 1.19 | 307 | 33.6 | 23.6 | 14.2 | 134 | 1.03 | 1.05 |
| ghcn_daily | source scan | 0.74 | 0.74 |  |  | 10.0 |  |  |  |  |  |
| fhvhv_trips | mt_zstd | 1.22 | 1.19 | 0.81 | 1,288 | 20.3 | 15.7 | 40.1 | 329 | 1.07 | 1.11 |
| fhvhv_trips | mt_zstd_dict | 1.14 | 1.11 | 0.74 | 1,163 | 18.7 | 14.1 | 32.0 | 265 | 1.00 | 1.00 |
| fhvhv_trips | mu_parquet_zstd | 1.32 | 1.29 | 0.92 | 1,456 | 22.0 | 17.3 | 19.6 | 165 | 1.17 | 1.25 |
| fhvhv_trips | source scan | 0.37 | 0.37 |  |  | 4.7 |  |  |  |  |  |
| github_events | mt_zstd | 1.05 | 1.01 | 0.95 | 8,706 | 15.6 | 15.0 | 99.4 | 818 | 1.70 | 1.79 |
| github_events | mt_zstd_dict | 0.62 | 0.59 | 0.53 | 4,862 | 8.8 | 8.1 | 55.3 | 464 | 1.00 | 1.00 |
| github_events | mu_parquet_zstd | 0.45 | 0.42 | 0.35 | 3,263 | 6.1 | 5.4 | 36.8 | 315 | 0.71 | 0.67 |
| github_events | source scan | 0.07 | 0.07 |  |  | 0.6 |  |  |  |  |  |
| reviews | mt_zstd | 1.78 | 1.72 | 1.32 | 1,299 | 28.0 | 23.8 | 139.0 | 1,138 | 0.94 | 0.93 |
| reviews | mt_zstd_dict | 1.87 | 1.83 | 1.43 | 1,404 | 26.3 | 22.0 | 111.0 | 914 | 1.00 | 1.00 |
| reviews | mu_parquet_zstd | 1.59 | 1.55 | 1.15 | 1,133 | 23.4 | 19.2 | 95.6 | 790 | 0.85 | 0.81 |
| reviews | source scan | 0.40 | 0.39 |  |  | 4.2 |  |  |  |  |  |
| trades | mt_zstd | 1.13 | 1.02 | 0.68 | 364 | 20.4 | 14.1 | 34.3 | 283 | 1.00 | 1.00 |
| trades | mt_zstd_dict | 1.05 | 1.03 | 0.68 | 365 | 19.9 | 13.6 | 33.1 | 273 | 1.00 | 1.00 |
| trades | mu_parquet_zstd | 1.10 | 1.07 | 0.72 | 389 | 20.6 | 14.3 | 18.7 | 158 | 1.04 | 1.06 |
| trades | source scan | 0.35 | 0.35 |  |  | 6.3 |  |  |  |  |  |
| pageviews | mt_zstd | 3.37 | 3.24 | 1.84 | 486 | 46.9 | 28.7 | 141.4 | 1,938 | 0.96 | 0.92 |
| pageviews | mt_zstd_dict | 3.53 | 3.39 | 1.99 | 526 | 46.8 | 28.6 | 126.1 | 1,816 | 1.00 | 1.00 |
| pageviews | mu_parquet_zstd | 3.35 | 3.21 | 1.81 | 479 | 45.2 | 27.0 | 104.2 | 1,640 | 0.95 | 0.91 |
| pageviews | source scan | 1.40 | 1.40 |  |  | 18.2 |  |  |  |  |  |
| price_paid | mt_zstd | 2.22 | 2.09 | 1.40 | 1,154 | 32.2 | 23.5 | 79.9 | 866 | 1.05 | 1.07 |
| price_paid | mt_zstd_dict | 2.08 | 2.00 | 1.31 | 1,080 | 29.5 | 20.8 | 60.8 | 714 | 1.00 | 1.00 |
| price_paid | mu_parquet_zstd | 2.28 | 2.21 | 1.52 | 1,253 | 33.6 | 24.9 | 53.2 | 654 | 1.10 | 1.16 |
| price_paid | source scan | 0.70 | 0.69 |  |  | 8.7 |  |  |  |  |  |
| isd_lite | mt_zstd | 1.31 | 1.29 | 0.88 | 355 | 25.5 | 18.6 | 30.3 | 251 | 1.03 | 1.04 |
| isd_lite | mt_zstd_dict | 1.29 | 1.26 | 0.85 | 342 | 24.8 | 17.9 | 31.4 | 259 | 1.00 | 1.00 |
| isd_lite | mu_parquet_zstd | 1.40 | 1.36 | 0.95 | 383 | 24.0 | 17.1 | 9.3 | 82 | 1.08 | 1.12 |
| isd_lite | source scan | 0.41 | 0.41 |  |  | 6.9 |  |  |  |  |  |

### 5.3 Open

Opening the sstable, per open. The read bytes include the whole
`CompressionInfo.db` for `mt` and the whole `Filter.db` for both formats.

| Dataset | mt_zstd CPU (us) | mt_zstd KiB | mt_zstd ops | mt_zstd_dict CPU (us) | mt_zstd_dict KiB | mt_zstd_dict ops | mu_parquet_zstd CPU (us) | mu_parquet_zstd KiB | mu_parquet_zstd ops |
|---|---|---|---|---|---|---|---|---|---|
| drive_stats | 512 | 476 | 18 | 647 | 584 | 19 | 840 | 356 | 17 |
| ghcn_daily | 434 | 364 | 17 | 555 | 472 | 18 | 300 | 152 | 16 |
| fhvhv_trips | 430 | 316 | 17 | 563 | 428 | 18 | 371 | 136 | 16 |
| github_events | 741 | 836 | 21 | 858 | 948 | 22 | 336 | 172 | 16 |
| reviews | 604 | 640 | 19 | 723 | 748 | 20 | 404 | 228 | 16 |
| trades | 426 | 292 | 17 | 549 | 404 | 18 | 327 | 116 | 16 |
| pageviews | 978 | 3,112 | 38 | 1,071 | 3,220 | 39 | 758 | 2,792 | 36 |
| price_paid | 600 | 1,136 | 23 | 736 | 1,244 | 24 | 474 | 876 | 21 |
| isd_lite | 418 | 300 | 17 | 551 | 408 | 18 | 310 | 108 | 16 |

### 5.4 Full scan

| Dataset | Config | CPU (s) | CPU per row (ns) | Instructions per row | Read (MiB) | Read ops | CPU / dict | Bytes / dict |
|---|---|---|---|---|---|---|---|---|
| drive_stats | mt_zstd | 1.09 | 3,037 | 58,978 | 21.3 | 179 | 1.00 | 1.41 |
| drive_stats | mt_zstd_dict | 1.09 | 3,048 | 58,053 | 15.1 | 130 | 1.00 | 1.00 |
| drive_stats | mu_parquet_zstd | 0.97 | 2,723 | 53,431 | 10.9 | 88 | 0.89 | 0.72 |
| ghcn_daily | mt_zstd | 0.93 | 238 | 5,426 | 29.8 | 247 | 0.96 | 1.05 |
| ghcn_daily | mt_zstd_dict | 0.96 | 247 | 5,396 | 28.3 | 235 | 1.00 | 1.00 |
| ghcn_daily | mu_parquet_zstd | 0.89 | 228 | 4,960 | 13.2 | 106 | 0.92 | 0.46 |
| fhvhv_trips | mt_zstd | 0.90 | 1,423 | 26,722 | 39.8 | 327 | 1.00 | 1.26 |
| fhvhv_trips | mt_zstd_dict | 0.90 | 1,425 | 25,670 | 31.6 | 262 | 1.00 | 1.00 |
| fhvhv_trips | mu_parquet_zstd | 0.70 | 1,109 | 23,437 | 19.5 | 157 | 0.78 | 0.62 |
| github_events | mt_zstd | 0.37 | 3,399 | 57,840 | 97.5 | 789 | 1.46 | 1.83 |
| github_events | mt_zstd_dict | 0.25 | 2,327 | 31,578 | 53.2 | 434 | 1.00 | 1.00 |
| github_events | mu_parquet_zstd | 0.15 | 1,366 | 22,738 | 35.6 | 285 | 0.59 | 0.67 |
| reviews | mt_zstd | 0.77 | 760 | 14,661 | 137.0 | 1,105 | 1.01 | 1.26 |
| reviews | mt_zstd_dict | 0.77 | 752 | 13,248 | 109.0 | 880 | 1.00 | 1.00 |
| reviews | mu_parquet_zstd | 0.58 | 568 | 12,126 | 94.0 | 753 | 0.76 | 0.86 |
| trades | mt_zstd | 0.74 | 396 | 8,542 | 34.0 | 281 | 0.99 | 1.04 |
| trades | mt_zstd_dict | 0.75 | 402 | 8,578 | 32.7 | 270 | 1.00 | 1.00 |
| trades | mu_parquet_zstd | 0.62 | 334 | 7,957 | 18.7 | 150 | 0.83 | 0.57 |
| pageviews | mt_zstd | 1.21 | 321 | 5,880 | 87.2 | 706 | 1.02 | 1.21 |
| pageviews | mt_zstd_dict | 1.19 | 313 | 5,633 | 71.8 | 583 | 1.00 | 1.00 |
| pageviews | mu_parquet_zstd | 1.22 | 321 | 5,785 | 52.4 | 420 | 1.03 | 0.73 |
| price_paid | mt_zstd | 1.15 | 950 | 17,474 | 64.6 | 525 | 1.01 | 1.42 |
| price_paid | mt_zstd_dict | 1.14 | 940 | 16,622 | 45.4 | 372 | 1.00 | 1.00 |
| price_paid | mu_parquet_zstd | 1.03 | 847 | 15,675 | 38.7 | 310 | 0.90 | 0.85 |
| isd_lite | mt_zstd | 0.85 | 342 | 7,709 | 30.1 | 249 | 0.96 | 0.97 |
| isd_lite | mt_zstd_dict | 0.88 | 356 | 7,634 | 31.0 | 256 | 1.00 | 1.00 |
| isd_lite | mu_parquet_zstd | 0.74 | 298 | 6,828 | 9.2 | 74 | 0.84 | 0.30 |

### 5.5 Point queries

Per query, averaged over the 1000 queries of a run.

Whole partition:

| Dataset | Config | Rows per query | CPU per query (us) | Instructions per query (M) | KiB read per query | Read ops per query | CPU / dict | Bytes / dict | Ops / dict |
|---|---|---|---|---|---|---|---|---|---|
| drive_stats | mt_zstd | 1,125 | 3,421.0 | 66.77 | 73.3 | 1.0 | 1.00 | 1.38 | 1.00 |
| drive_stats | mt_zstd_dict | 1,125 | 3,417.9 | 65.71 | 53.0 | 1.0 | 1.00 | 1.00 | 1.00 |
| drive_stats | mu_parquet_zstd | 1,125 | 3,915.2 | 73.33 | 357.9 | 36.1 | 1.15 | 6.75 | 35.44 |
| ghcn_daily | mt_zstd | 101 | 36.2 | 0.63 | 6.4 | 1.1 | 0.94 | 1.04 | 1.00 |
| ghcn_daily | mt_zstd_dict | 101 | 38.3 | 0.62 | 6.1 | 1.1 | 1.00 | 1.00 | 1.00 |
| ghcn_daily | mu_parquet_zstd | 101 | 166.7 | 2.63 | 61.1 | 9.5 | 4.35 | 9.97 | 8.68 |
| fhvhv_trips | mt_zstd | 2,479 | 3,572.0 | 66.37 | 165.3 | 1.8 | 1.00 | 1.26 | 1.13 |
| fhvhv_trips | mt_zstd_dict | 2,479 | 3,567.5 | 63.74 | 131.7 | 1.6 | 1.00 | 1.00 | 1.00 |
| fhvhv_trips | mu_parquet_zstd | 2,479 | 3,094.7 | 60.92 | 263.0 | 40.0 | 0.87 | 2.00 | 24.56 |
| github_events | mt_zstd | 3 | 21.6 | 0.22 | 8.1 | 1.1 | 1.18 | 1.22 | 1.00 |
| github_events | mt_zstd_dict | 3 | 18.4 | 0.13 | 6.6 | 1.1 | 1.00 | 1.00 | 1.00 |
| github_events | mu_parquet_zstd | 3 | 114.5 | 1.35 | 74.7 | 5.6 | 6.24 | 11.26 | 4.98 |
| reviews | mt_zstd | 16 | 26.6 | 0.35 | 9.2 | 1.1 | 1.03 | 1.10 | 1.00 |
| reviews | mt_zstd_dict | 16 | 25.7 | 0.30 | 8.3 | 1.1 | 1.00 | 1.00 | 1.00 |
| reviews | mu_parquet_zstd | 16 | 172.7 | 2.88 | 107.9 | 8.6 | 6.72 | 12.94 | 7.59 |
| trades | mt_zstd | 68,131 | 27,277.5 | 582.51 | 1,276.4 | 10.5 | 0.98 | 1.04 | 1.04 |
| trades | mt_zstd_dict | 68,131 | 27,812.4 | 584.86 | 1,226.0 | 10.0 | 1.00 | 1.00 | 1.00 |
| trades | mu_parquet_zstd | 68,131 | 23,195.1 | 543.96 | 795.0 | 47.0 | 0.83 | 0.65 | 4.69 |
| pageviews | mt_zstd | 2 | 20.9 | 0.12 | 9.9 | 2.0 | 1.07 | 1.04 | 1.00 |
| pageviews | mt_zstd_dict | 2 | 19.6 | 0.10 | 9.5 | 2.0 | 1.00 | 1.00 | 1.00 |
| pageviews | mu_parquet_zstd | 2 | 117.0 | 1.60 | 76.2 | 6.9 | 5.97 | 7.98 | 3.52 |
| price_paid | mt_zstd | 2 | 20.1 | 0.14 | 9.0 | 1.8 | 1.03 | 1.07 | 1.00 |
| price_paid | mt_zstd_dict | 2 | 19.4 | 0.11 | 8.4 | 1.8 | 1.00 | 1.00 | 1.00 |
| price_paid | mu_parquet_zstd | 2 | 239.0 | 3.26 | 125.0 | 17.2 | 12.31 | 14.89 | 9.78 |
| isd_lite | mt_zstd | 8,667 | 3,051.0 | 67.62 | 114.1 | 1.2 | 0.97 | 0.97 | 0.87 |
| isd_lite | mt_zstd_dict | 8,667 | 3,152.4 | 66.97 | 117.5 | 1.3 | 1.00 | 1.00 | 1.00 |
| isd_lite | mu_parquet_zstd | 8,667 | 2,813.4 | 61.29 | 130.0 | 24.3 | 0.89 | 1.11 | 17.99 |

Slice of up to 100 rows:

| Dataset | Config | Rows per query | CPU per query (us) | Instructions per query (M) | KiB read per query | Read ops per query | CPU / dict | Bytes / dict | Ops / dict |
|---|---|---|---|---|---|---|---|---|---|
| drive_stats | mt_zstd | 97 | 332.0 | 6.21 | 19.2 | 1.0 | 1.00 | 1.29 | 1.00 |
| drive_stats | mt_zstd_dict | 97 | 333.4 | 6.05 | 14.8 | 1.0 | 1.00 | 1.00 | 1.00 |
| drive_stats | mu_parquet_zstd | 97 | 1,095.1 | 19.22 | 310.3 | 28.2 | 3.28 | 20.93 | 27.78 |
| ghcn_daily | mt_zstd | 18 | 23.7 | 0.36 | 6.9 | 1.1 | 0.91 | 1.02 | 1.00 |
| ghcn_daily | mt_zstd_dict | 18 | 26.0 | 0.35 | 6.7 | 1.1 | 1.00 | 1.00 | 1.00 |
| ghcn_daily | mu_parquet_zstd | 18 | 154.1 | 2.38 | 60.5 | 9.3 | 5.93 | 9.00 | 8.55 |
| fhvhv_trips | mt_zstd | 98 | 201.8 | 3.61 | 34.1 | 1.0 | 1.01 | 1.22 | 1.00 |
| fhvhv_trips | mt_zstd_dict | 98 | 200.5 | 3.29 | 27.9 | 1.0 | 1.00 | 1.00 | 1.00 |
| fhvhv_trips | mu_parquet_zstd | 98 | 393.7 | 6.64 | 157.0 | 22.0 | 1.96 | 5.63 | 21.80 |
| github_events | mt_zstd | 19 | 45.2 | 0.63 | 15.9 | 1.1 | 1.22 | 1.34 | 1.00 |
| github_events | mt_zstd_dict | 19 | 37.1 | 0.40 | 11.8 | 1.1 | 1.00 | 1.00 | 1.00 |
| github_events | mu_parquet_zstd | 19 | 126.8 | 1.51 | 72.6 | 5.9 | 3.42 | 6.13 | 5.21 |
| reviews | mt_zstd | 52 | 82.4 | 1.42 | 36.8 | 1.1 | 1.06 | 1.21 | 1.01 |
| reviews | mt_zstd_dict | 52 | 77.4 | 1.22 | 30.3 | 1.1 | 1.00 | 1.00 | 1.00 |
| reviews | mu_parquet_zstd | 52 | 215.2 | 3.59 | 109.0 | 8.9 | 2.78 | 3.60 | 7.82 |
| trades | mt_zstd | 100 | 103.3 | 2.04 | 29.6 | 1.0 | 0.95 | 1.04 | 1.00 |
| trades | mt_zstd_dict | 100 | 109.1 | 2.07 | 28.6 | 1.0 | 1.00 | 1.00 | 1.00 |
| trades | mu_parquet_zstd | 100 | 246.6 | 4.54 | 58.9 | 6.2 | 2.26 | 2.06 | 6.15 |
| pageviews | mt_zstd | 1 | 20.0 | 0.12 | 9.9 | 2.0 | 1.01 | 1.03 | 1.00 |
| pageviews | mt_zstd_dict | 1 | 19.8 | 0.10 | 9.6 | 2.0 | 1.00 | 1.00 | 1.00 |
| pageviews | mu_parquet_zstd | 1 | 116.2 | 1.59 | 75.9 | 6.9 | 5.88 | 7.89 | 3.49 |
| price_paid | mt_zstd | 1 | 19.9 | 0.13 | 9.0 | 1.8 | 1.00 | 1.06 | 1.00 |
| price_paid | mt_zstd_dict | 1 | 20.0 | 0.10 | 8.5 | 1.8 | 1.00 | 1.00 | 1.00 |
| price_paid | mu_parquet_zstd | 1 | 242.5 | 3.26 | 124.8 | 17.2 | 12.14 | 14.67 | 9.66 |
| isd_lite | mt_zstd | 100 | 111.7 | 2.42 | 24.6 | 1.0 | 0.90 | 0.97 | 1.00 |
| isd_lite | mt_zstd_dict | 100 | 124.0 | 2.34 | 25.3 | 1.0 | 1.00 | 1.00 | 1.00 |
| isd_lite | mu_parquet_zstd | 100 | 269.7 | 4.85 | 65.1 | 11.0 | 2.17 | 2.57 | 10.95 |

Single row:

| Dataset | Config | Rows per query | CPU per query (us) | Instructions per query (M) | KiB read per query | Read ops per query | CPU / dict | Bytes / dict | Ops / dict |
|---|---|---|---|---|---|---|---|---|---|
| drive_stats | mt_zstd | 1 | 36.0 | 0.53 | 13.4 | 1.0 | 1.00 | 1.26 | 1.00 |
| drive_stats | mt_zstd_dict | 1 | 36.0 | 0.46 | 10.7 | 1.0 | 1.00 | 1.00 | 1.00 |
| drive_stats | mu_parquet_zstd | 1 | 803.5 | 13.96 | 304.6 | 27.1 | 22.33 | 28.54 | 26.78 |
| ghcn_daily | mt_zstd | 1 | 21.1 | 0.29 | 7.0 | 1.1 | 0.95 | 1.03 | 1.00 |
| ghcn_daily | mt_zstd_dict | 1 | 22.2 | 0.28 | 6.8 | 1.1 | 1.00 | 1.00 | 1.00 |
| ghcn_daily | mu_parquet_zstd | 1 | 148.8 | 2.32 | 60.2 | 9.3 | 6.69 | 8.89 | 8.54 |
| fhvhv_trips | mt_zstd | 1 | 61.8 | 1.02 | 28.4 | 1.0 | 1.00 | 1.22 | 1.00 |
| fhvhv_trips | mt_zstd_dict | 1 | 61.6 | 0.81 | 23.3 | 1.0 | 1.00 | 1.00 | 1.00 |
| fhvhv_trips | mu_parquet_zstd | 1 | 277.4 | 4.37 | 152.2 | 21.1 | 4.50 | 6.52 | 20.92 |
| github_events | mt_zstd | 1 | 25.4 | 0.29 | 12.5 | 1.1 | 1.23 | 1.34 | 1.00 |
| github_events | mt_zstd_dict | 1 | 20.6 | 0.16 | 9.3 | 1.1 | 1.00 | 1.00 | 1.00 |
| github_events | mu_parquet_zstd | 1 | 110.7 | 1.30 | 70.9 | 5.8 | 5.39 | 7.63 | 5.11 |
| reviews | mt_zstd | 1 | 48.5 | 0.76 | 31.0 | 1.1 | 1.10 | 1.21 | 1.00 |
| reviews | mt_zstd_dict | 1 | 44.2 | 0.61 | 25.7 | 1.1 | 1.00 | 1.00 | 1.00 |
| reviews | mu_parquet_zstd | 1 | 184.7 | 3.03 | 104.3 | 8.6 | 4.18 | 4.06 | 7.53 |
| trades | mt_zstd | 1 | 62.4 | 1.20 | 27.8 | 1.0 | 0.90 | 1.04 | 1.00 |
| trades | mt_zstd_dict | 1 | 68.9 | 1.23 | 26.8 | 1.0 | 1.00 | 1.00 | 1.00 |
| trades | mu_parquet_zstd | 1 | 210.5 | 3.75 | 57.9 | 6.0 | 3.05 | 2.16 | 6.01 |
| pageviews | mt_zstd | 1 | 21.3 | 0.12 | 10.0 | 2.0 | 1.07 | 1.04 | 1.00 |
| pageviews | mt_zstd_dict | 1 | 20.0 | 0.10 | 9.6 | 2.0 | 1.00 | 1.00 | 1.00 |
| pageviews | mu_parquet_zstd | 1 | 118.4 | 1.60 | 76.0 | 6.9 | 5.92 | 7.89 | 3.49 |
| price_paid | mt_zstd | 1 | 19.6 | 0.13 | 9.1 | 1.8 | 0.99 | 1.08 | 1.00 |
| price_paid | mt_zstd_dict | 1 | 19.8 | 0.10 | 8.4 | 1.8 | 1.00 | 1.00 | 1.00 |
| price_paid | mu_parquet_zstd | 1 | 242.4 | 3.26 | 125.2 | 17.3 | 12.24 | 14.99 | 9.76 |
| isd_lite | mt_zstd | 1 | 77.3 | 1.66 | 23.7 | 1.0 | 0.88 | 0.98 | 1.00 |
| isd_lite | mt_zstd_dict | 1 | 87.9 | 1.59 | 24.3 | 1.0 | 1.00 | 1.00 | 1.00 |
| isd_lite | mu_parquet_zstd | 1 | 235.9 | 4.14 | 64.2 | 10.9 | 2.68 | 2.64 | 10.81 |

### 5.6 Run-to-run variation

The largest spread of the CPU time, (maximum - minimum) / median, over the
three runs (open: 12 runs), for each benchmark:

| Benchmark | Largest CPU spread | Where |
|---|---|---|
| write | 1.6% | price_paid mu_parquet_zstd |
| open | 54.0% | ghcn_daily mt_zstd |
| full_scan | 7.6% | drive_stats mu_parquet_zstd |
| partition | 14.6% | pageviews mt_zstd_dict |
| slice | 3.9% | price_paid mt_zstd |
| row | 7.8% | price_paid mt_zstd |

The open benchmark varies by up to 54%. It takes under 1.1 ms, so
scheduling noise of a few hundred microseconds shows. The whole-partition
benchmark varies by up to 14.6%, on pageviews with `mt_zstd_dict`, whose
queries take about 20 us each. The other benchmarks vary by at most 7.8%.

## 6. Analysis

### 6.1 Layout of the Parquet files

From `parquet_layout.py`. "Mean page" is the stored bytes of all leaves,
page headers and dictionary pages included, divided by the number of data
pages. "Rows per page" is rows times leaves
divided by data pages.

With the default row group target of 1 MiB, the files have 10 to 94 row
groups. The footer has a record for each leaf in each row group, so it is
largest for drive_stats: 184 KiB for 17 row groups of 171 leaves.

| Dataset | Leaves | Metadata leaves | Row groups | Rows per row group | Data pages | Mean page (B) | Rows per page | Metadata leaves share | Footer (B) |
|---|---|---|---|---|---|---|---|---|---|
| drive_stats | 171 | 2 | 17 | 21,016 | 14,787 | 759 | 4,132 | 3.3% | 188,580 |
| ghcn_daily | 10 | 2 | 13 | 299,444 | 6,088 | 2,257 | 6,394 | 43.7% | 7,935 |
| fhvhv_trips | 28 | 2 | 21 | 30,131 | 10,498 | 1,937 | 1,688 | 6.7% | 36,999 |
| github_events | 12 | 2 | 36 | 3,016 | 4,066 | 9,167 | 320 | 0.6% | 24,325 |
| reviews | 12 | 2 | 94 | 10,843 | 10,587 | 9,301 | 1,155 | 2.9% | 65,315 |
| trades | 11 | 2 | 20 | 92,876 | 5,562 | 3,504 | 3,674 | 0.4% | 12,639 |
| pageviews | 6 | 2 | 51 | 74,278 | 6,714 | 8,178 | 3,385 | 20.5% | 18,960 |
| price_paid | 18 | 2 | 39 | 31,083 | 12,295 | 3,290 | 1,775 | 8.3% | 41,218 |
| isd_lite | 12 | 2 | 10 | 247,772 | 6,774 | 1,411 | 4,389 | 0.9% | 7,769 |

### 6.2 Size

Three properties of the format explain why Parquet is smaller. Their
relative weight was not measured.

- Each leaf holds values of one column, so similar values sit together. The
  writer picks a delta, dictionary or plain encoding per page before
  compression (`sstable-parquet-format.md`, section 3.6).
- ZSTD compresses a Parquet page of up to tens of kilobytes with a 128 KiB
  window. `mt` compresses each 4 KiB chunk alone. A dictionary gives each
  chunk shared context, but not the context of its neighbours.
- `mt` stores per-row framing, such as flags, lengths and timestamp deltas.
  Parquet stores the row structure in definition levels and the two metadata
  leaves.

The dictionary narrows the gap where 4 KiB chunks share vocabulary: JSON
payloads (github_events), repeated SMART fields (drive_stats) and addresses
(price_paid). It helps little on ghcn_daily and trades, whose bytes are
mostly numbers. On isd_lite, which is also numeric, it hurts: the Data file
of `mt_zstd_dict` is 3% larger than that of `mt_zstd`. The cause was not
investigated. Parquet keeps the largest lead on exactly these three
datasets.

The timestamps are a large part of some files. The tool gives every row
the timestamp base plus its line number in `data.jsonl`. When the file order
differs from the clustering order, consecutive rows in the sstable have
unrelated timestamps. In ghcn_daily, the source is ordered by date and the
partitions by station, so `_scylla_ts` takes 44% of the Parquet file:

| Leaf | Stored (KiB) | Share of file | Data pages | Mean page (B) | Chunks with a dictionary |
|---|---|---|---|---|---|
| _scylla_ts | 5,871 | 43.5% | 806 | 7,459 | 0 |
| value | 4,749 | 35.2% | 806 | 6,033 | 0 |
| obs_date | 751 | 5.6% | 806 | 954 | 0 |
| element | 702 | 5.2% | 806 | 891 | 13 |
| obs_time | 543 | 4.0% | 806 | 690 | 13 |
| station_id | 363 | 2.7% | 117 | 3,178 | 0 |
| mflag | 279 | 2.1% | 212 | 1,350 | 13 |
| sflag | 113 | 0.8% | 806 | 144 | 13 |
| _scylla_kind | 29 | 0.2% | 806 | 37 | 13 |
| qflag | 18 | 0.1% | 117 | 155 | 13 |

`mt` stores the same timestamps, as row liveness timestamps, so both formats
pay for them. In trades and isd_lite, the file order is the clustering
order, and `_scylla_ts` takes 0.3% and 0.6% of the file.

### 6.3 Point queries

A Parquet reader finds the row ordinal in the trie index. It then reads, for
every leaf, the page that holds the row. A cursor decompresses and decodes
the whole page that holds the row (`sstables/parquet/reader.hh`). So a
single-row query costs about one page read and one page decode per leaf.
`mt` reads and decompresses one block of the Data file: one 4 KiB chunk, or
the compressed form of one 64 KiB row index block for a large partition.

The evidence in the tables:

- **Read requests follow the leaf count.** With the index pages cached
  after the first queries, `mt_zstd_dict` makes 1 to 2 read requests per
  single-row query. `mu_parquet_zstd` makes up to one per leaf: 6.0 for trades
  (11 leaves), 6.9 for pageviews (6), 9.3 for ghcn_daily (10), 10.9 for
  isd_lite (12), 17.3 for price_paid (18) and 21.1 for fhvhv_trips (28). The
  pageviews and price_paid counts include about one index read, as for
  `mt`, because their `Partitions.db` is larger than what the queries
  cache. The fetcher reads two ranges with one request when their extents,
  aligned to the disk's read alignment (4 KiB here), overlap or touch
  (`fetcher.hh`). So small chunks of adjacent leaves share requests:
  drive_stats needs 27 requests for 171 leaves, and github_events 5.8 for
  12.
- **Bytes follow the page sizes.** A page holds at least 8 KiB of raw
  values, so its stored size depends on the column. A single-row query reads
  about one stored page per leaf, each rounded up to whole 4 KiB blocks,
  plus index pages. That is 60 KiB for ghcn_daily, 64 KiB for isd_lite and
  305 KiB for drive_stats.
- **CPU follows the leaves and the rows per page.** Decoding a page decodes
  hundreds to thousands of values to return one. drive_stats, with 171
  leaves, costs 22 times the CPU of `mt`. price_paid, with 18 leaves of
  mostly text and about 1,800 rows per page, costs 12 times. isd_lite has
  the lowest ratio, 2.7, because its `mt` row read is expensive
  (section 6.8).
- **Large partitions amortise the cost.** A whole-partition read decodes
  each page once for many rows. For trades (68,131 rows per query on
  average), isd_lite (8,667 rows) and fhvhv_trips (2,479 rows), Parquet
  costs 0.83, 0.89 and 0.87 of the CPU of `mt`. For drive_stats (1,125 rows
  of 171 leaves), it costs 1.15. For the other datasets, whose partitions
  average 2 to 101 rows, it costs 4.4 to 12.3 times.
- **Slices fall in between.** A slice of up to 100 rows costs 2.0 to 12.1
  times the CPU of `mt`. It is cheapest where the slice is 100 rows
  (fhvhv_trips, isd_lite, trades), and as expensive as a row read where the
  slice is one row (pageviews, price_paid).

For whole partitions of trades, Parquet reads 0.65 of the bytes of `mt`,
with 47 requests against 10. The fetcher reads the pages of each leaf with
requests of their own, unless they lie in adjacent blocks, so its requests
are smaller: about 17 KiB on average, against 123 KiB for `mt`. In
isd_lite, a partition read issues 24 requests against 1.3, and reads 1.11
times the bytes of `mt`. A partition there is about 33 KiB of the Parquet
file, spread over 12 leaves. A hypothesis consistent with this: rounding
each request to whole 4 KiB blocks, and reading the whole first and last
page of each leaf, adds more bytes than the partition holds.

### 6.4 Full scans

A full scan costs less CPU with Parquet on eight datasets: 0.59 to 0.92
of `mt_zstd_dict`. Parquet also executes fewer user-mode instructions per
row on these eight. The gain is largest on github_events and reviews, where
large text values dominate and Parquet decompresses fewer bytes. On
pageviews, whose rows hold one int behind a long text partition key, a
Parquet scan costs 1.03 of the CPU and executes 3% more instructions per
row.

A scan reads each byte of the Parquet Data file once, except the footer,
which the open reads. So it reads 0.30 to 0.86 of the bytes of `mt`. Both
formats read in requests of about 128 KiB, so Parquet also issues 0.29 to
0.86 of the read requests. A full scan reads each row group of up to 2 MiB
through one input stream, in file order
(`parquet_max_streamed_row_group_size_in_kb`). The row groups of these
files hold at most about 1 MiB, so every row group is read this way.

### 6.5 Writes

Net of the source scan, a write costs 0.67 to 1.25 of the CPU of
`mt_zstd_dict`. Parquet is cheaper on github_events (0.67), reviews (0.81)
and pageviews (0.91). There, compression of text is a large part of the
cost. A hypothesis: Parquet compresses fewer, larger pages, which costs
less per byte. The dictionary also speeds up `mt` there: `mt_zstd` costs
1.79 times `mt_zstd_dict` net on github_events.

Parquet is dearer on fhvhv_trips (1.25) and price_paid (1.16), and 5% to
12% dearer on the other four datasets. Profiles of the writes of
fhvhv_trips, price_paid and isd_lite show where the time goes. They were
taken with `perf record -e cpu-clock:u` at 5 kHz, without call graphs, and
the samples were split by the time of each write. The table gives the
difference in milliseconds per write, `mu_parquet_zstd` minus
`mt_zstd_dict`:

| Work | fhvhv_trips | price_paid | isd_lite |
|---|---|---|---|
| Parquet column writers and file writer | +341 | +497 | +338 |
| Of which inserts into dictionaries | +107 | +130 | +44 |
| Of which RLE and bit-packing of levels and indices | +59 | +84 | +68 |
| A second walk over the cells of each row, for statistics | +128 | +121 | +136 |
| Serializing the row: the mapping writer against the `mx` writer, each with its walk over the cells | -90 | -212 | -147 |
| ZSTD | -159 | -150 | -232 |
| Other | -36 | -57 | -86 |
| Total | +184 | +199 | +9 |

So the extra cost is work per value, not the choice of an encoding for
each page. Computing the sizes of the candidate encodings and encoding the
pages take 13 to 28 ms per write. A Parquet write does two kinds of work
that an `mt` write does not:

- Each value passes through a column writer. The writer stores it in the
  page's buffer, inserts it into the chunk's dictionary while the
  dictionary is active, and appends its levels to the RLE/bit-packing
  encoders. A dictionary stays active until it outgrows its page limit or a
  page is cheaper without it, and it starts again in each row group.
- The sstable writer walks the cells of each row a second time, in
  `collect_cells()`, to collect the statistics and the large data records.
  The `mx` writer does this in the walk that writes the row.

Less compression work offsets part of this, because Parquet compresses
fewer bytes. Serializing a row costs less in the mapping writer than in
the `mx` writer.

The isd_lite profile shows almost no extra cost, against 1.12 in section
5.2. Two more runs of the write benchmark of isd_lite gave 1.13 and 1.01,
with the same instruction counts. So the write ratios vary between runs of
the tool (section 7).

### 6.6 Opening an sstable

Opening a Parquet sstable reads and parses the footer. Opening
an `mt` sstable reads the whole `CompressionInfo.db`, which holds the chunk
offsets and, for `mt_zstd_dict`, the dictionary. In these runs, opening a
Parquet sstable reads fewer bytes than opening `mt_zstd_dict` on every
dataset. It costs less CPU on every dataset except drive_stats, whose footer
of 184 KiB describes 17 row groups of 171 leaves. There, it costs 840 us
against 647 us. These costs are below 1.1 ms, and a node opens an sstable
once.

### 6.7 The trades run

Each dataset except trades took 20 seconds to 2 minutes. trades took
about 7 minutes. The slow phase is the whole-partition benchmark, in all
three configurations.

- trades has 28 partitions of 36,551 to 302,218 rows. The benchmark reads
  1000 partitions chosen uniformly with replacement. So one run reads
  68,131,000 rows, 36.7 times the dataset.
- One run of that benchmark takes 23 to 28 seconds in each configuration.
  Nine measured runs and three unmeasured validation passes take about 5.2
  of the 7.0 minutes of the dataset.
- The CPU per row is about the same as in a full scan. For `mt_zstd_dict`,
  it is 408 ns in a partition read and 402 ns in a full scan. For
  `mu_parquet_zstd`, it is 340 ns and 334 ns.
- Parquet issues 4.7 times the read requests of `mt` in this benchmark, for
  0.65 times the bytes (section 6.3).

So the run time is a consequence of the benchmark's design on a dataset of
few, large partitions. It is not a pathology of the Parquet reader or
writer, and it does not bias the comparison: every configuration reads the
same partitions.

### 6.8 Two weather time series: isd_lite and ghcn_daily

Both datasets are NOAA station observations with int values, and both
have one partition per station. They differ in shape:

| Property | ghcn_daily | isd_lite |
|---|---|---|
| Values per row | 1 (`element` is a clustering column) | Up to 8, one column each |
| Partitions | 38,071 | 286 |
| Rows per partition, median | 71 | 8,699 |
| Leaves | 10 | 12 |
| File order | Date first, so not the clustering order | The clustering order |
| `_scylla_ts` share of the Parquet file | 43.5% | 0.6% |

The leaves of isd_lite:

| Leaf | Stored (KiB) | Share of file | Data pages | Mean page (B) | Chunks with a dictionary |
|---|---|---|---|---|---|
| air_temp | 2,039 | 21.6% | 773 | 2,702 | 1 |
| wind_speed | 1,820 | 19.3% | 767 | 2,430 | 10 |
| wind_direction | 1,735 | 18.4% | 730 | 2,434 | 10 |
| dew_point | 1,574 | 16.7% | 657 | 2,454 | 2 |
| sea_level_pressure | 1,097 | 11.6% | 503 | 2,232 | 0 |
| sky_condition | 422 | 4.5% | 443 | 975 | 10 |
| precip_1h | 252 | 2.7% | 419 | 615 | 10 |
| obs_time | 153 | 1.6% | 778 | 201 | 0 |
| precip_6h | 146 | 1.5% | 74 | 2,015 | 3 |
| _scylla_ts | 59 | 0.6% | 778 | 78 | 0 |
| _scylla_kind | 28 | 0.3% | 778 | 37 | 10 |
| station_id | 8 | 0.1% | 74 | 117 | 0 |

The effects:

- **Size.** Parquet takes 0.29 of `mt_zstd_dict` on isd_lite and 0.47 on
  ghcn_daily. Per cell, it stores 0.74 bytes on isd_lite and 1.42 on
  ghcn_daily. `mt_zstd_dict` stores 2.51 and 3.05. On isd_lite, each value
  column holds the hourly series of one station in time order, and the
  timestamp leaves cost little. In ghcn_daily, unrelated row timestamps take
  44% of the file.
- **Writes and full scans.** Net of the source scan, a write costs 1.12 of
  the CPU of `mt` on isd_lite and 1.05 on ghcn_daily. A full scan costs
  0.84 and 0.92.
- **Whole partitions.** On isd_lite, Parquet costs 0.89 of the CPU of `mt`.
  On ghcn_daily, with 101 rows per query on average, it costs 4.4 times.
- **Single rows.** Parquet costs 236 us per row on isd_lite and 149 us on
  ghcn_daily, about one page per leaf in both. `mt` costs 88 us and 22 us.
  An isd_lite partition is about 111 KiB of the `mt` Data file, so `mt`
  reads the compressed form of one 64 KiB row index block (24 KiB per query
  against 7 KiB on ghcn_daily) and decodes up to about 1,500 rows. So the
  ratio is 2.7 on isd_lite and 6.7 on ghcn_daily. The ratio is lower
  because `mt` costs more, not because Parquet costs less.

## 7. Limitations

- **No PGO.** A default release build uses profile-guided optimization,
  with the profile in `pgo/profiles`. That profile was recorded before
  Parquet sstables existed. It covers the `mt` reader and writer, and no
  function of the Parquet code. So the benchmark uses a release build
  without PGO, which compiles both formats alike. A default release build
  favours `mt`: in a run with the default profile, a Parquet write cost
  0.68 to 1.58 of `mt` instead of 0.67 to 1.25, and the ratios of reads
  differed by at most 14%. This bias stays until the training workloads of
  the profile include Parquet tables.
- **Variation between runs.** Seastar ran the reactor on CPU 2, a
  performance core, in every run. Its sibling hyperthread, CPU 3, was not
  reserved, and the load from outside the container was not recorded.
  Section 5.6 measures the variation within one run of the tool, and it is
  small. Between runs, the net write ratio of isd_lite was 1.12, 1.13 and
  1.01, with the same instruction counts. So a ratio of CPU times that
  differs from 1 by less than about 10% may not be significant.
- **One sstable per configuration.** Each configuration is one sstable
  written from one memtable. The benchmark does not measure compaction,
  memtable flush beyond the sstable writer, reads that merge several
  sstables, or the effect of sstable count.
- **No concurrency.** One reader runs at a time on one shard. Parquet issues
  more, smaller reads per point query. On a loaded disk, their latency and
  their share of the device's IOPS could matter more than here.
- **No row cache.** Every point query reads the Data file. A node with a
  warm row cache reads sstables less often.
- **Storage.** The files are on btrfs with transparent ZSTD compression,
  over LUKS encryption, on an NVMe SSD. Seastar's direct I/O may be served
  differently on such a file system, and the page cache was not dropped.
  This affects wall time, which the analysis does not use. It may also
  affect the system part of CPU time. User-mode instruction counts should not be affected.
- **Small sstables.** Each input is about 400 MB of JSON lines. The
  `mt_zstd_dict` sstables are 16 to 110 MiB and the `mu_parquet_zstd` sstables 9
  to 95 MiB (section 5.1). The Parquet files have 10 to 94 row groups. Larger
  sstables have more row groups, but the same row group and page sizes, so
  the per-query costs should change little. This is not verified.
- **Dictionary trained on the same data.** The dictionary is trained on
  samples of the data it then compresses. This is what production does for
  the sstables written after a dictionary is trained, for example by a major
  compaction. Data written later, with a dictionary trained on older data,
  may compress less well.
- **One timestamp per row.** All cells of a row share one timestamp, and
  there are no TTLs or deletions. So the Parquet files have only two
  metadata leaves. Data with per-cell timestamps, TTLs or tombstones would
  add metadata leaves to Parquet and metadata to `mt`.
- **Three runs.** Medians of three runs hide little noise here (section 5.6),
  but they are not a statistical test.
- **Licences.** The datasets are not part of the repository. Backblaze
  Drive Stats requires attribution to Backblaze and may not be sold.
  Amazon Reviews 2023 is published for research and has no explicit
  licence. GH Archive has no explicit licence, and the event contents are
  subject to GitHub's terms. Binance market data is published under its
  terms of use, without an open licence. ISD-Lite is limited to US
  stations, because the non-US data in ISD may not be redistributed (WMO
  Resolution 40). The other sources are public domain or under open
  licences (section 4).

## 8. How to reproduce

Run these commands from the repository root, inside the dbuild container
(`tools/toolchain/dbuild`). `DATA` and `RESULTS` are directories of your
choice outside the repository. The downloads take about 3 GB, the prepared
datasets about 3.5 GB and the results about 1.5 GB.

1. Download and convert the datasets. This needs network access and, for
   `fhvhv_trips`, the Python module `pyarrow`.

        test/perf/sstable_datasets/prepare_all.sh $DATA

   To prepare one dataset, name it:

        test/perf/sstable_datasets/prepare_all.sh $DATA isd_lite

   For isd_lite, `download.sh` fetches the station list, asks
   `conv_isd_lite.py --candidates` for the 600 candidate stations, and
   fetches their 2023 files four at a time.

   It writes `$DATA/prepared/<name>/{schema.cql,data.jsonl,meta.json}` and
   validates each dataset. Each converter selects its subset by a fixed
   rule, so the subsets are the same as long as the source files do not
   change. The sources may change or disappear.

2. Build Scylla in release mode, without PGO.

        ./configure.py --mode=release --use-profile ""
        ninja build/release/scylla

3. Run every dataset, one after the other. The scripts use
   `build/dev/scylla` unless `SCYLLA` names another binary. In release
   mode, the nine datasets take about 15 minutes.

        SCYLLA=build/release/scylla test/perf/sstable_datasets/run_all.sh $DATA $RESULTS

   To run one dataset:

        SCYLLA=build/release/scylla test/perf/sstable_datasets/run_dataset.sh $DATA/prepared/trades $RESULTS/trades

   Extra arguments go to the tool, for example `--runs 5 --keys 2000`.
   An output directory must not hold the sstables of an earlier run.

4. Make the tables of this document.

        python3 test/perf/sstable_datasets/results_tables.py $RESULTS --datasets $DATA
        python3 test/perf/sstable_datasets/parquet_layout.py $RESULTS
        python3 test/perf/sstable_datasets/parquet_layout.py $RESULTS --leaves ghcn_daily
        python3 test/perf/sstable_datasets/parquet_layout.py $RESULTS --leaves isd_lite

   `results_tables.py --table summary` prints one table. Both scripts need
   only the Python standard library.
