# Animelist 144M Relational Join Pipeline & Tableau BI

> **Joining 144,530,442 raw records into 39,607 matched user summaries locally on 4GB RAM at $0 cloud cost.**

[![R](https://img.shields.io/badge/R-4.6.1-276DC3?logo=r&logoColor=white)](https://www.r-project.org/)
[![Tidyverse](https://img.shields.io/badge/Package-tidyverse%20%7C%20readr-1A162D)](https://www.tidyverse.org/)
[![Tableau Public](https://img.shields.io/badge/BI-Tableau%20Public-E97627?logo=tableau&logoColor=white)](https://public.tableau.com/)
[![Cloud OpEx](https://img.shields.io/badge/Cloud%20Cost-%240%20Local%20Run-2EA44F)](#machine-specifications--hardware-constraints)

---

## Overview

This project demonstrates a **memory-aware local ETL and relational join pipeline** built in R (`tidyverse` & `readr`) to process **144.53M+ raw records** across two large Animelist tables (`35,305,695` rating records and `109,224,747` user interaction records) without cloud infrastructure or out-of-memory crashes. By enforcing strict 32-bit integer type casting, early filtering, and pre-join aggregation, the workflow compresses raw data by **99.97%** into a clean `39,607 × 3` BI-ready summary (`1.01 MB`) for interactive exploration in Tableau Public.

---

## Machine Specifications & Hardware Constraints

All ingestion, cleaning, relational joins, and exports were executed locally under strict entry-level hardware constraints:

| Component | Specification | Operational Constraint & Strategy |
| :--- | :--- | :--- |
| **Processor** | Intel Core i3 @ 1.2GHz | Entry-level local CPU tier; requires streamlined vector operations (`dplyr`/`readr`). |
| **Total Physical RAM** | 4.0 GB | Hard physical ceiling; prevents naive Cartesian or unaggregated multi-million-row joins. |
| **Usable Free RAM** | ~2.0 GB | Remaining headroom after Windows 10 OS overhead; active RStudio footprint kept at **391 MiB**. |
| **Execution Environment** | Local Disk (Windows 10, R 4.6.1) | **100% offline execution ($0 cloud OpEx)** with zero external cluster or database server dependency. |

---

## System Architecture

The pipeline follows a four-stage **Filter-and-Aggregate-Before-Join** architecture designed to minimize memory spikes before executing the relational `inner_join`:

```text
+-----------------------------------+     +------------------------------------+
|       RAW RATING TABLE (CSV)      |     |        RAW USER TABLE (CSV)        |
|   35,305,695 rows | 13 variables  |     |  109,224,747 rows | 3 variables    |
+-----------------+-----------------+     +------------------+-----------------+
                  |                                          |
                  v                                          v
+-----------------------------------+     +------------------------------------+
|  STAGE 1: RATING ETL & DEDUPE     |     |   STAGE 2: USER ETL & PRE-ROLLUP   |
|  - Cast user_id, my_score -> int  |     |   - Cast user_id, rating -> int    |
|  - Filter my_score > 0 & !is.na() |     |   - Filter rating > 0 & !is.na()   |
|  - Distinct user/profile pairs    |     |   - Group by user_id & summarise   |
|  -> 17,159,610 rows (4 vars)      |     |   -> 313,670 active users (3 vars) |
+-----------------+-----------------+     +------------------+-----------------+
                  |                                          |
                  +--------------------+---------------------+
                                       |
                                       v
                  +-----------------------------------------+
                  |      STAGE 3: RELATIONAL INNER JOIN     |
                  |  - inner_join(..., by = "user_id")      |
                  |  - Select & deduplicate user metrics    |
                  |  -> 39,607 matched users × 3 columns    |
                  +--------------------+--------------------+
                                       |
                                       v
                  +-----------------------------------------+
                  |       STAGE 4: BI EXPORT & TABLEAU      |
                  |  - Animelist_144M_relational_join_data  |
                  |  - 1.01 MB CSV (99.97% row reduction)   |
                  |  -> Interactive Tableau Public BI       |
                  +-----------------------------------------+
```

---

## R Data Pipeline (`Animelist_144M_relational_join_data_script.R`)

### Complete Pipeline Script

```r
library(tidyverse)
library(readr)

# 1. Dual Raw Ingestion & Inspection
data_raw_rating <- read_csv(file.choose())
data_raw_rating

data_raw_user <- read_csv(file.choose())
data_raw_user

# 2. 35.31M Rating Filtering & Deduplication
cleaned_rating_35M_data <- data_raw_rating %>%
  mutate(
    user_id  = as.integer(user_id),
    my_score = as.integer(my_score)
  ) %>%
  filter(
    my_score > 0,
    !is.na(user_id),
    !is.na(username)
  ) %>%
  distinct(user_id, username, gender, genre)

cleaned_rating_35M_data

# 3. 109.22M User Data Cleaning & Pre-Join Rollup
cleaned_user_109M_data <- data_raw_user %>%
  mutate(
    user_id = as.integer(user_id),
    rating  = as.integer(rating)
  ) %>%
  filter(
    rating > 0,
    !is.na(user_id),
    !is.na(rating)
  ) %>%
  distinct() %>%
  group_by(user_id) %>%
  summarise(
    Avg_Rating_109M   = mean(rating, na.rm = TRUE),
    Total_Rating_109M = n(),
    .groups = "drop"
  ) %>%
  arrange(desc(Total_Rating_109M))

cleaned_user_109M_data

# 4. Relational Inner Join & Compact BI CSV Export
final_joined_144M_data <- cleaned_user_109M_data %>%
  inner_join(cleaned_rating_35M_data, by = "user_id") %>%
  select(user_id, Avg_Rating_109M, Total_Rating_109M) %>%
  distinct() %>%
  arrange(desc(Total_Rating_109M))

final_joined_144M_data
glimpse(final_joined_144M_data)

write.csv(
  final_joined_144M_data,
  "Animelist_144M_relational_join_data.csv",
  row.names = FALSE
)
getwd()
```

### Step-by-Step Pipeline Description

1. **Dual Raw Ingestion (`Lines 1–9`):** Streams both local CSV files (`35,305,695` rating rows and `109,224,747` user rows) into R using `readr::read_csv()` for fast, low-overhead parsing.
2. **35.31M Rating Table ETL (`Lines 10–18`):** Converts `user_id` and `my_score` to compact 32-bit integers (`as.integer()`), drops invalid/zero ratings (`my_score <= 0`) and missing keys, and deduplicates across `(user_id, username, gender, genre)`—reducing the table to **17,159,610** distinct records across 4 variables.
3. **109.22M User Table ETL & Rollup (`Lines 20–34`):** Casts `user_id` and `rating` to integers, removes non-positive or missing ratings, deduplicates rows, and aggregates at the `user_id` grain (`Avg_Rating_109M` and `Total_Rating_109M`). This compresses **109.22M** raw rows into **313,670** active user profiles prior to joining.
4. **Relational Inner Join & Export (`Lines 36–48`):** Safely executes `inner_join(..., by = "user_id")` on the pre-aggregated user table, retains the 3 core BI columns (`user_id`, `Avg_Rating_109M`, `Total_Rating_109M`), sorts descending by rating volume, and writes a lightweight **1.01 MB** (`1007.8 KB`) CSV (`39,607 × 3`) to disk for Tableau Public.

---

## Live RStudio Console & Global Environment Telemetry

During local execution on R `4.6.1`, RStudio's Global Environment and Console verified zero crashes and strict memory discipline:

* **Active RStudio Memory Footprint:** `391 MiB` (well within the ~2.0 GB usable RAM ceiling; `0` crashes).
* **Global Environment Object Lineage:**
  * `data_raw_rating`: `35,305,695 obs. of 13 variables`
  * `data_raw_user`: `109,224,747 obs. of 3 variables`
  * `cleaned_rating_35M_data`: `17,159,610 obs. of 4 variables`
  * `cleaned_user_109M_data`: `313,670 obs. of 3 variables`
  * `final_joined_144M_data`: `39,607 obs. of 3 variables` (`1007.8 KB` exported CSV)

### Live Console Output (`glimpse(final_joined_144M_data)`)

```text
> glimpse(final_joined_144M_data)
Rows: 39,607
Columns: 3
$ user_id           <int> 283786, 336459, 312302, 57684, 71931, 299795, 321704, 34...
$ Avg_Rating_109M   <dbl> 6.731675, 5.650661, 8.501685, 9.998310, 5.045777, 3.8128...
$ Total_Rating_109M <int> 12865, 8622, 8011, 7693, 6619, 6224, 4916, 4550, 4451, 4...
> write.csv(final_joined_144M_data,
+   'Animelist_144M_relational_join_data.csv',
+   row.names = FALSE)
> getwd()
[1] "C:/Users/user/Documents"
```

---

## Dashboard Metrics & Scale KPIs

The exported dataset powers the **Animelist 144M Relational Join Data Pipeline Dashboard** in Tableau Public:

| Metric / KPI | Value | Description |
| :--- | :---: | :--- |
| **Raw Rating Data Rows** | `35.31M` (`35,305,695`) | Initial rating records ingested across 13 variables. |
| **Raw User Profile Rows** | `109.22M` (`109,224,747`) | Initial user rating interaction records ingested across 3 variables. |
| **Total Raw Volume Processed** | `144.53M` (`144,530,442`) | Combined raw records processed locally at `$0` cloud cost. |
| **Matched User Profiles in BI** | `39,607` | Deduplicated users matched across both datasets (`39,607 × 3`). |
| **Row Compression Ratio** | `99.97%` | Reduction from 144.53M raw rows to 39,607 BI-ready summary rows. |
| **Dashboard Sum of Ratings** | `7.96M` | Aggregate `Total_Rating_109M` volume across the 39,607 matched users. |
| **Dashboard Sum of Avg Scores** | `0.31M` | Cumulative `Avg_Rating_109M` metric displayed across user ID views. |

---

## Actionable Insights & Business Takeaways

### 1. Analytical & Product Insights
* **Power Rater Concentration:** High-volume contributors drive disproportionate catalog coverage—led by top user `user_id = 283786` with **12,865** valid ratings (mean score `6.73`), followed by `336459` (**8,622** ratings, mean `5.65`) and `312302` (**8,011** ratings, mean `8.50`).
* **Distinct Rater Scoring Profiles:** Among top power raters, mean scores span from harsher critics (`3.81` for `user_id = 299795` across `6,224` ratings) to highly generous raters (`9.998` for `user_id = 57684` across `7,693` ratings).
* **Volume-Weighted Scoring Recommendation:** Because individual user averages vary widely (`3.81` to `9.998`), recommendation engines and catalog benchmarks should **weight `Avg_Rating_109M` by `Total_Rating_109M`** to isolate reliable critic signals and prevent low-sample bias.

### 2. Data Engineering & BI Operations Takeaways
* **Pre-Join Aggregation Eliminates Memory Bottlenecks:** Rolling up the 109.22M user table to `313,670` user-level summaries *before* executing `inner_join` prevented row explosion and kept active RStudio memory at **391 MiB** on a 4GB RAM machine.
* **Instant Local BI Refreshes ($0 OpEx):** Compressing 144.53M raw rows into a **1.01 MB** summary CSV (`99.97%` compression) allows Tableau Public dashboards to load and filter 39,607 user profiles instantaneously without paid cloud warehousing.

---

## Author

**Niaz Mohammad Shoyab**  
*Junior Data Analyst & Pipeline Developer*  
* **GitHub:** [github.com/talkmridul-bit](https://github.com/talkmridul-bit)  
* **LinkedIn:** [linkedin.com/in/niaz-shoyab-495061b8](https://www.linkedin.com/in/niaz-shoyab-495061b8)  
* **Email:** talkmridul@gmail.com