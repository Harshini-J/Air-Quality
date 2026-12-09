# Air Quality by County: Project Report

**Harshini Jegannath (harshinij) · MPCS 53014 Big Data Application Architecture · Final Project**

Live app: https://d31seoxh32a0ao.cloudfront.net · Code and setup: [README.md](README.md)

---

## 1. Summary

Air Quality by County is designed to answer two main questions for any county in the United States: how clean is the air, and when is the air quality at its worst? The application combines ten years of historical EPA air quality data (2015–2024, approximately 37 GB of CSV files) with live hourly readings from AirNow. It follows the Lambda Architecture, consisting of three layers:

- A **batch layer** using HDFS and Hive to process historical EPA data and generate views by county, month, and hour of the day.
- A **speed layer** that processes hourly AirNow readings through Kafka and Spark Streaming.
- A **serving layer** consisting of four HBase tables that provide data to a web application hosted on AWS.

In addition, a Spark ML model predicts whether the next day's air quality will be Moderate or worse, and a TLA+ model checks whether each live reading is counted exactly once under the modeled conditions.

This report describes the implementation, findings, challenges encountered during development, solutions, and limitations of the project. The README provides instructions for running each component.

---

## 2. Goals

1. Allow users to select a county by name and view its current, yearly, monthly, and hourly air quality information.
2. Implement the speed layer using an actual live data source rather than replayed historical or artificially generated data.
3. Design the serving tables so that the speed layer can incrementally update the aggregates computed from ten years of historical data.
4. Use the shared class cluster responsibly by storing data in HDFS, using the `harshinij_` naming prefix, and running Spark Streaming only when needed.

---

## 3. Data

| Source | Contents | Size |
|---|---|---|
| EPA AirData, daily AQI by county, 2015–2024 | One row per county per day, containing AQI, its category, and the pollutant that determined the AQI | 3,253,719 rows |
| EPA AirData, hourly PM2.5 (parameter 88101) and ozone (44201), 2015–2024 | One row per monitoring station per hour | 157,893,459 rows combined |
| EPA AirData, monitoring sites | Monitoring station names and locations | |
| AirNow `/aq/data/` web service | Live hourly PM2.5 and ozone readings from monitoring stations across the US | Approximately 2,200 readings per hour |

The EPA dataset consists of 31 ZIP files, totaling approximately 1.2 GB when compressed and 37 GB when extracted as CSV files. I selected PM2.5 and ozone for the hourly views because these two pollutants contribute to most unhealthy air quality days in the US.

Two characteristics of the dataset influenced the design:

- **Uneven monitor coverage.** Only 636 counties have hourly PM2.5 monitors, while 834 counties have ozone monitors.
- **AQI values beyond the standard scale.** Although the standard AQI scale ends at 500, dust storms in Mono County, California caused PM10 AQI values to exceed 500 on 303 days.

---

## 4. Batch layer

### Ingestion

The `getAirQuality.sh` script downloads all 31 ZIP files. The `ingestAirQuality.sh` script extracts each file directly into HDFS using `unzip -p … | tail -n +2 | hdfs dfs -put -`, removing the CSV header in the process. This avoids storing the uncompressed CSV files on the cluster's local disk. I later moved the original ZIP files to HDFS as well to reduce local disk usage on the shared cluster.

### Cleaning

Since the EPA CSV files contain quoted fields, the raw external Hive tables use `OpenCSVSerde`, which reads every column as a string. I then created clean ORC tables using `create table … stored as orc as select …`, with the following transformations:

- Extracted the year, month, and hour from the date and time fields.
- Converted pollutant readings and AQI values to appropriate numeric types.
- Combined PM2.5 and ozone readings into a single hourly table using `union all`, with a separate `pollutant` column to distinguish them.

Using ORC significantly reduced the storage requirements. The resulting table containing 157.9 million hourly readings occupies only 241 MB.

### Transformation into batch views

| View | Built by | Row key |
|---|---|---|
| `harshinij_aq_counties` | `select distinct` on state and county codes and names | `17031` |
| `harshinij_aq_county_month` | `group by` county, year, and month to calculate the number of days, total AQI (capped at 500), and the number of days in each of the six AQI categories | `17031202306` |
| `harshinij_aq_county_hour` | `group by` county, pollutant, and hour of the day to calculate the number of readings and the sum of readings multiplied by 1,000 | `17031PM2507` |

The batch views are loaded into HBase using Hive's HBase storage handler, with the aggregate values stored as 8-byte binary counters.

An important design decision was to store **totals and counts rather than averages**. The web application calculates averages directly from these values (for example, `aqi_total / days`). This allows the speed layer to incrementally update the aggregates using atomic HBase `Increment` operations, rather than having to recalculate a stored average.

To verify the batch results, I checked Cook County for June 2023. The county recorded 30 days with a total AQI of 3,261, giving an average AQI of approximately 109. During this month, 13 days were classified as unhealthy for sensitive groups, 2 as unhealthy, and 2 as very unhealthy due to Canadian wildfire smoke. I verified that the corresponding values in HBase matched the Hive results.

![Batch layer: rows in the hourly table](screenshots/batch-count.png)

---

## 5. Serving layer

The web application is built using React and hosted on S3 and CloudFront. It uses API Gateway and a Lambda function to retrieve data from HBase through its REST server. All these components are deployed as a single CloudFormation stack named `student-harshinij-air-quality`.

- **Read-only API.** The API restricts access to the four `harshinij_aq_*` tables. The HBase REST server remains private and is accessible only by the Lambda function within the cluster's network.
- **Efficient county lookups.** Each county lookup requires three prefix scans using the county code. These requests run in parallel, allowing the full county page to load in approximately 130–220 ms.
- **Web application.** I implemented `AirQualityApp.jsx` with state and county dropdowns, four air quality panels, and color-coded AQI categories. I based the application on my Week 6 weather delays by route project and removed unnecessary components, including the flight lookup and the weather reporting form with its login functionality and Kafka producer.

![Cook County, Illinois, 2023](screenshots/cook-county-full.png)

---

## 6. Speed layer

### Feeder

The Java application `StreamAirQualityIntoKafka` runs in the background using an hourly timer. Each execution makes one request to the AirNow API for the last two complete hours of readings across the US, returning approximately 4,300 readings. The feeder converts the incoming data to match the keys and units used by the batch layer:

- Extracts the county code from the monitoring site code.
- Converts ozone concentrations from ppb to ppm.
- Converts UTC timestamps to local standard time using each state's time zone offset, matching the EPA hourly dataset.

Readings from outside the US and readings with missing values (-999) are filtered out, leaving approximately 3,400–3,500 readings per execution. The remaining readings are published to the Kafka topic `airquality_harshinij`, using the monitoring site as the message key. The AirNow API key is provided through an environment variable and entered without echoing it, so it is not stored on the shared `hadoop` account.

### Spark Streaming

The Scala application `StreamAirQuality` consumes readings from the Kafka topic. For each incoming reading, it performs the following steps:

1. Retrieves the timestamp of the last counted reading for the monitoring site and pollutant from `harshinij_aq_latest`.
2. Skips the reading if its timestamp is not newer than the stored timestamp.
3. Otherwise, increments the counters in `harshinij_aq_county_hour` and stores the latest reading in `harshinij_aq_latest`, which is used by the "Right now" panel.

### Why two hours, and the duplicate check

AirNow publishes hourly observations with a delay, and some readings arrive later than others. Retrieving two hours of data helps capture late readings but also means that most readings are received twice. The duplicate check prevents these overlapping observations from being counted again. In one run that caught up on 29 hours of data, the Spark job processed 99,560 readings, added 49,870 new readings, and skipped 49,690 duplicates.

### Running on demand

The feeder runs continuously, while the Spark Streaming job is started only when needed and stopped after processing the accumulated readings. This avoids unnecessarily occupying resources on the shared cluster. Kafka retains the readings between runs, and the Spark job resumes from its last committed offsets. I used `--master local[2]` because processing a few thousand readings per hour does not require YARN.

![Feeder log](screenshots/feeder-log.png)

![Spark Streaming catching up](screenshots/spark-streaming.png)

---

## 7. Checking the speed layer with TLA+

The duplicate detection mechanism follows a check-then-act pattern: it reads the stored timestamp, determines whether a reading is new, and then updates HBase. When multiple Spark tasks execute concurrently, this approach could cause readings to be counted twice or skipped.

I modeled the speed layer using TLA+ in `tla/speed_layer.tla`. The model includes two Spark tasks, a 1 AM reading sent twice, and a 2 AM reading sent once. The invariant checks that every reading is counted exactly once after all readings have been processed.

| Model | TLC result |
|---|---|
| Current implementation: messages keyed by site and sent oldest first | Passes: 45 states, 30 distinct states |
| Messages assigned to any partition | Fails: a reading can be counted twice or skipped |
| A newer reading is sent before an older reading | Fails: the older reading is skipped |

The third case identified an actual issue in the implementation. Originally, the feeder published readings in the order returned by the AirNow API, which did not guarantee chronological ordering. Based on the TLA+ result, I modified the feeder to sort readings by hour before publishing them to Kafka.

![TLC result](screenshots/tla-pass.png)

---

## 8. Forecasting with Spark ML

**Question:** Will tomorrow's AQI in a county be above 50 (Moderate or worse)?

**Method:** The Spark ML application, `ml/aq_forecast.scala`, joins the daily AQI table with itself to pair each county's daily AQI with its AQI on the following day. The model uses a `Pipeline` consisting of `OneHotEncoder` to capture seasonal patterns through the month, `VectorAssembler`, and `LogisticRegression`. The model is trained on data from 2015–2023 and tested on 2024 data, which was not included during training.

| Result | Value |
|---|---|
| Test days (2024, all counties) | 320,946 |
| Next day Moderate or worse | 26.0% |
| Model accuracy | **81.4%** |
| Always predicting "Good" | 74.0% |
| Predicting tomorrow's category based on today's category | 81.4% |
| Cook County in December, live AQI of 38 | 19.8% probability of Moderate or worse tomorrow; prediction is Good |

**Interpretation:** The model outperforms the baseline of always predicting "Good" by 7.4 percentage points but achieves the same accuracy as the persistence baseline, which assumes tomorrow's air quality category will be the same as today's. This suggests that air quality is highly persistent from one day to the next. Today's AQI provides most of the predictive information, while the month contributes relatively little additional information. Including yesterday's AQI and the county as additional features might improve performance over the persistence baseline, but I did not explore this further.

![Forecast output](screenshots/forecast.png)

---

## 9. What the data shows

- **Impact of wildfire smoke.** Cook County's worst year in the dataset was 2023, with 34 unhealthy days. The average AQI reached 109 in June 2023 due to smoke from Canadian wildfires.
- **Ozone and PM2.5 peak at different times.** In Cook County, ozone concentrations increase from approximately 18 ppb in the early morning to 41 ppb between 1 and 3 PM, as sunlight contributes to ozone formation. PM2.5 concentrations are highest at night, reaching approximately 9.9 µg/m³, when air near the ground is relatively still.
- **Uneven monitoring coverage.** Many counties have only ozone monitors or no hourly monitors at all. The web application explicitly indicates when a measurement is unavailable rather than displaying an unexplained empty panel.
- **Live readings agree with EPA's AQI calculation.** For example, a PM2.5 concentration of 11.9 µg/m³ corresponds to an AQI of 56, matching the value reported by AirNow.

---

## 10. Deployment and orchestration

**Deployment:** The web application is deployed as a single CloudFormation stack consisting of Lambda, API Gateway, S3, and CloudFront. The `deploy.sh` script packages the Lambda function and updates the stack, while `deploy-site.sh` builds the React application and uploads it to S3.

**Orchestration:** Each component runs according to its own schedule:

- The batch layer runs as a sequence of scripts that download and ingest the data, create clean Hive tables, compute batch views, and load the results into HBase. These scripts can be rerun when EPA publishes data for a new year.
- The feeder runs continuously using its own hourly timer.
- The Spark Streaming job runs on demand to process accumulated live readings.

In a production environment, I would automate these workflows using a scheduling tool such as cron or Airflow. For this project, I kept batch processing and Spark Streaming execution manual to avoid running unnecessary services on the shared class cluster.

---

## 11. Problems found and how they were solved

| Problem | Cause | Fix |
|---|---|---|
| The deployed API timed out when connecting to HBase | The shared class configuration still referenced the previous cluster's HBase REST server | Modified `deploy.sh` to accept `HBASE_REST_URL` and redeployed using the current cluster's address |
| Spark Streaming failed with `NoClassDefFoundError` for an AWS authentication class | Kafka's MSK authentication mechanism could not locate the required class through Spark's class loading configuration | Added the uber JAR to `--driver-class-path` |
| Only 10 out of 3,539 readings reached HBase | Using `.map(...).print()` did not guarantee that every message was processed | Replaced it with `foreachRDD` to process every message and commit Kafka offsets |
| Readings could be skipped when received out of order | The TLA+ model identified an ordering problem in the duplicate detection logic | Modified the feeder to sort readings chronologically before publishing |
| A Beeline query failed with `user=anonymous` | The connection was established without specifying a username | Connected using `-n hadoop` |
| Downloaded ZIP files occupied space on the shared local disk | The download script retained the original ZIP files locally | Moved the ZIP files to HDFS and removed the local copies |

---

## 12. Limitations and future work

**Limitations:**

- **Approximate local time conversion.** For states spanning multiple time zones, such as Indiana, Kentucky, Tennessee, and Texas, the feeder uses the standard-time offset of the state's main time zone.
- **Preliminary live readings.** AirNow readings have not yet undergone EPA's validation process. Additionally, the application displays hourly AQI rather than the NowCast AQI used by AirNow.gov, so the displayed values may differ slightly.
- **Batch-only monthly view.** The speed layer does not update the monthly aggregates because the final daily AQI is only available after the day ends.
- **Freshness of live readings.** The "Right now" panel reflects the most recent Spark Streaming execution. Even immediately after a run, readings are typically one to two hours behind real time.
- **Forecast performance.** The logistic regression model achieves the same accuracy as the persistence baseline rather than improving upon it.

**Future work:**

- Integrate the forecast into the web application using today's live AQI.
- Include yesterday's AQI and the county as additional features in the forecasting model.
- Automate job execution using a workflow scheduling tool instead of running jobs manually.
- Add a month filter that allows users to compare a particular month across multiple years.

---

## 13. Conclusion

This project demonstrates an end-to-end implementation of the Lambda Architecture using real air quality data. The batch layer processes ten years of historical EPA data, while the speed layer processes live AirNow readings through Kafka and Spark Streaming. Both layers store their results in HBase, which provides data to a publicly accessible web application.

The main design decision was to store totals and counts instead of averages, allowing the speed layer to incrementally update the aggregates produced by the batch layer. Modeling the speed layer with TLA+ helped identify and resolve an ordering issue that could lead to incorrect counts. The Spark ML forecasting results also showed that air quality is highly persistent from one day to the next, with today's AQI providing most of the predictive information.

## **AI use**

I used Claude (Anthropic) as an AI assistant throughout this project. It helped with the following:

- **Code:** Claude drafted portions of the following components, which I then ran, tested, and modified:
  - The AirNow feeder and Spark Streaming job (`speed/`).
  - The air quality web page and modifications to the course web application template (`web/air-quality/`).
  - The TLA+ model of the speed layer (`tla/`).
- **Debugging:** It helped analyze error messages and logs, including the HBase connection timeout caused by the old cluster address, the Spark classpath error, and the issue where only 10 readings per batch were processed.
- **Writing:** It assisted in drafting the README and this project report, which I subsequently reviewed and edited.

All remaining coding and the execution, testing, and deployment of the project were done by me.