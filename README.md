# Air Quality by County
 
**Harshini Jegannath (harshinij) · MPCS 53014 Big Data Application Architecture · Final project**
 
**Live app:** https://d31seoxh32a0ao.cloudfront.net

**Video link:** https://uchicago.hosted.panopto.com/Panopto/Pages/Viewer.aspx?id=323d32a5-03a2-4b55-acff-b51a017e7109&start=0

**Report:** [REPORT.md](REPORT.md)

Air Quality by County is designed to answer two main questions for any county in the United States: how clean is the air, and when is the air quality at its worst? The application combines ten years of historical EPA air quality data (2015–2024) with live hourly readings from AirNow. It follows the Lambda Architecture, with a batch layer that processes historical EPA data, a speed layer that processes real-time AirNow readings, and a serving layer that uses HBase tables to support the web application. In addition, a Spark ML model predicts whether the next day's air quality will be Moderate or worse, and a TLA+ model verifies that each live reading is counted exactly once by the speed layer.

---

## 1. What the app shows

The user selects a state, county, and year, and the web application displays the following information:

| Panel | Data | Layer |
|---|---|---|
| **Right now** | The latest PM2.5 and ozone readings from each monitoring station in the county, including AQI, pollutant value, and observation time. The highest AQI in the county is displayed using a color-coded badge. | Speed |
| **Average AQI by year** | The average AQI and the number of unhealthy days (AQI above 100) for each year from 2015 to 2024. | Batch |
| **Month by month** | The average AQI and the number of days in each EPA air quality category for every month of the selected year, displayed using color-coded bars. | Batch |
| **Time of day** | The average PM2.5 and ozone concentrations for each hour of the day using data since 2015. The speed layer continuously updates these averages with new readings. | Batch + speed |

**Examples worth exploring:**

- **Cook County, Illinois, 2023:** The county recorded 34 unhealthy days. The average AQI reached 109 in June 2023 due to smoke from Canadian wildfires.
- **Cook County, time of day:** Ozone concentrations peak between 1 and 3 PM at approximately 41 ppb, while PM2.5 concentrations are highest at night at approximately 9.9 µg/m³.
- **Mono County, California:** Dust storms caused PM10 AQI values to exceed 500 on 303 days, going beyond the upper limit of the standard AQI scale.

![Cook County, Illinois, 2023: all four panels](screenshots/cook-county-full.png)

![A county without an hourly PM2.5 monitor](screenshots/no-monitor-note.png)

---
 
## 2. Architecture
 
```mermaid
flowchart LR
  subgraph Batch["Batch layer"]
    EPA["EPA AirData zips<br/>2015–2024"] --> HDFS["HDFS<br/>raw CSV"]
    HDFS --> Hive["Hive<br/>clean ORC tables"]
    Hive --> Views["Batch views<br/>by county, month, hour"]
  end
  subgraph Speed["Speed layer"]
    AirNow["AirNow API"] --> Feeder["Feeder (Java)<br/>every hour"]
    Feeder --> Kafka["Kafka topic<br/>airquality_harshinij"]
    Kafka --> Spark["Spark Streaming<br/>increment + put"]
  end
  subgraph Serving["Serving layer"]
    HBase["HBase<br/>harshinij_aq_*"] --> API["Lambda API"]
    API --> Web["Web app<br/>(CloudFront)"]
  end
  Views --> HBase
  Spark --> HBase
  Hive --> ML["Spark ML<br/>next-day forecast"]
```

| Layer | Flow |
|---|---|
| **Batch** | EPA AirData ZIP files → HDFS (raw CSV files) → Hive (clean ORC tables) → batch views aggregated by county, month, and hour → HBase |
| **Speed** | AirNow API → Java feeder (runs every hour) → Kafka (`airquality_harshinij`) → Spark Streaming → HBase (updates counters and stores the latest readings) |
| **Serving** | HBase (`harshinij_aq_*`) → Lambda API → web application hosted on CloudFront |
| **Analysis** | `harshinij_aq_daily_aqi` → Spark ML (logistic regression) → next-day air quality forecast |

### 2.1 Batch layer

**Data:** I used the pre-generated EPA AirData files (https://aqs.epa.gov/aqsweb/airdata/) for the years 2015–2024.

| File | Contents | Rows |
|---|---|---|
| `daily_aqi_by_county_YYYY` | Daily AQI for each county | 3,253,719 |
| `hourly_88101_YYYY` | Hourly PM2.5 readings at each monitoring station | 157,893,459 (combined) |
| `hourly_44201_YYYY` | Hourly ozone readings at each monitoring station | |
| `aqs_sites` | Monitoring station locations | |

The raw CSV files occupy approximately 37 GB in HDFS.

**Batch processing steps:**

| Script | What it does |
|---|---|
| `batch/checkSizes.sh` | Checks the availability and size of each EPA file before downloading. |
| `batch/getAirQuality.sh` | Downloads all 31 ZIP files using `wget`. |
| `batch/ingestAirQuality.sh` | Extracts each ZIP file directly into HDFS using `unzip -p … \| hdfs dfs -put -`. Each file type is stored in a separate directory, with the CSV header removed. |
| `batch/createAirQualityTables.hql` | Creates external Hive tables over the CSV files using `OpenCSVSerde`, since the EPA files contain quoted fields. It then creates clean ORC tables with appropriate data types: `harshinij_aq_sites`, `harshinij_aq_daily_aqi`, and `harshinij_aq_hourly` (containing both PM2.5 and ozone readings). |
| `batch/createAirQualityViews.hql` | Computes the batch views and loads them into HBase using Hive's HBase storage handler. |

**Batch views:**

| View | Row key | Columns |
|---|---|---|
| `harshinij_aq_counties` | County code, e.g., `17031` | `info:state_name`, `info:county_name` |
| `harshinij_aq_county_month` | County + year + month, e.g., `17031202306` | `aqi:days`, `aqi:aqi_total`, and the number of days in each AQI category (`good_days` … `hazardous_days`) |
| `harshinij_aq_county_hour` | County + pollutant + hour, e.g., `17031PM2507` | `reading:readings`, `reading:value_total_milli` |

![Batch layer: rows in harshinij_aq_hourly](screenshots/batch-count.png)

### 2.2 Speed layer

The speed layer processes live air quality readings from AirNow using Kafka and Spark Streaming.

| Part | What it does |
|---|---|
| `speed/Kafka_airquality` (Java), `StreamAirQualityIntoKafka` | Makes one request every hour to the AirNow `/aq/data/` web service to retrieve PM2.5 and ozone readings across the US for the previous two hours (approximately 4,300 readings). It converts the readings to the same keys and units used by the batch layer and publishes them to the Kafka topic `airquality_harshinij`, using the monitoring site as the message key. |
| `speed/speedlayer_airquality` (Scala), `StreamAirQuality` | Processes incoming readings using Spark Streaming. If a reading has already been counted, it is skipped. Otherwise, it **increments** the counters in `harshinij_aq_county_hour` and **puts** the latest reading into `harshinij_aq_latest`. |

**New HBase table for the speed layer:**

| Table | Row key | Columns |
|---|---|---|
| `harshinij_aq_latest` | Site + pollutant, e.g., `170313103PM25` | `now:site_name`, `now:utc`, `now:aqi`, `now:value` |

The monitoring site identifier consists of a two-digit state code, a three-digit county code, and a four-digit site code. Since the row key begins with the county identifier, a prefix scan using `17031` returns the latest readings from all monitoring stations in Cook County.

![Feeder log: readings sent every hour](screenshots/feeder-log.png)

![Readings in the Kafka topic](screenshots/kafka-messages.png)

![Spark Streaming catching up](screenshots/spark-streaming.png)

### 2.3 Serving layer and web app

The web application is built using React and hosted on S3 and CloudFront. It uses API Gateway and a Lambda function to retrieve data from HBase through its REST server. The application is deployed as a separate CloudFormation stack named `student-harshinij-air-quality`. The API restricts access to the four `harshinij_aq_*` serving tables through a single endpoint: `GET /api/tables/{table}/rows?prefix=…`.

| Page needs | Request |
|---|---|
| Counties in a state | Scan `harshinij_aq_counties` using the state code as the prefix |
| Years and months | Scan `harshinij_aq_county_month` using the county code as the prefix |
| Time of day | Scan `harshinij_aq_county_hour` using the county code as the prefix |
| Right now | Scan `harshinij_aq_latest` using the county code as the prefix |

The web application calculates averages directly from the stored totals and counts. For example, the average AQI is calculated as `aqi_total / days`.

### 2.4 Spark ML forecast

The Spark ML application, `ml/aq_forecast.scala`, runs in `spark-shell` and addresses the following question: **Will tomorrow's AQI in a county be above 50 (Moderate or worse)?**

- **Data:** The `harshinij_aq_daily_aqi` table is joined with itself to pair each county's daily AQI with its AQI on the following day.
- **Features:** The month, which is one-hot encoded to capture seasonal patterns, and the current day's AQI.
- **Model:** A Spark ML `Pipeline` consisting of `OneHotEncoder`, `VectorAssembler`, and `LogisticRegression`.
- **Split:** The model is trained using data from 2015–2023 and tested on 2024 data, which was not included during training.

| Result | Value |
|---|---|
| Test days (2024, all counties) | 320,946 |
| Days where the next day's AQI was Moderate or worse | 26.0% |
| Model accuracy | **81.4%** |
| Always predicting "Good" | 74.0% |
| Predicting tomorrow's category based on today's category | 81.4% |
| Cook County in December with today's live AQI of 38 | 19.8% probability of Moderate or worse tomorrow, resulting in a prediction of Good |

The model performs better than the baseline of always predicting "Good", but achieves the same accuracy as predicting tomorrow's air quality category based on today's category. This suggests that AQI is highly persistent from one day to the next. Today's AQI provides most of the predictive information, while the month contributes relatively little additional information.

![Spark ML forecast results](screenshots/forecast.png)

### 2.5 TLA+ model of the speed layer

I used `tla/speed_layer.tla` and `speed_layer.cfg` to model two Spark tasks processing air quality readings, including duplicate readings sent by the feeder. The invariant `Correct` verifies that once all readings have been processed, each reading has been counted exactly once.

| Version | TLC result |
|---|---|
| Current implementation: messages keyed by site and sent in chronological order | Passes (45 states, 30 distinct states) |
| Try 1: messages assigned to any partition (`KeyBySite == FALSE`) | Fails because readings from the same site can be processed by two different tasks, causing a reading to be counted twice or skipped. |
| Try 2: a newer reading is sent before an older reading | Fails because the older reading is skipped. |

The second experiment identified an actual issue in the implementation. Originally, the feeder published readings in the order returned by the AirNow API, which did not guarantee chronological ordering. Based on the TLA+ result, I modified the feeder to sort readings by hour before publishing them to Kafka.

![TLC: the speed layer model passes](screenshots/tla-pass.png)

---

## 3. Design reasoning, and paths not taken

**Dataset.** I chose the EPA air quality dataset because it is large, publicly available, and well documented. It also has a corresponding real-time data source through AirNow, which allowed me to implement a speed layer using actual live data. *Not taken:* datasets without a real-time source that would require holding back historical data or generating artificial data for the speed layer.

**Which pollutants.** The daily AQI dataset provides the overall AQI for each county. For the hourly analysis, I selected PM2.5 (parameter 88101, regulatory-grade monitors) and ozone (44201), since these two pollutants contribute to most unhealthy air quality days. *Not taken:* PM2.5 from non-regulatory monitors (88502), PM10, NO₂, and other pollutants, which would significantly increase the hourly data volume without adding much value to the page.

**Raw CSV in HDFS, ORC for clean tables.** Since the EPA CSV files contain quoted fields, I used `OpenCSVSerde` for the external Hive tables, which reads all columns as strings. The cleaned data is stored in ORC tables with appropriate data types. This reduces storage requirements significantly (157.9 million hourly rows occupy only 241 MB) and improves query performance.

**Totals, not averages.** The HBase views store totals and counts (`aqi_total` and `days`; `value_total_milli` and `readings`) rather than precomputed averages. The web application calculates the averages when displaying the results. This allows the speed layer to update the totals and counts using atomic HBase `Increment` operations. Pollutant values are multiplied by 1,000 and stored as `value_total_milli` so that integer counters can be used.

**Row keys.** Every row key begins with the county FIPS code, which combines the state and county codes (e.g., `17031`). This allows the web application to retrieve the relevant county data using one prefix scan per table. A separate county table maps these codes to state and county names, allowing users to select locations from dropdown menus instead of entering FIPS codes manually.

**AQI capped at 500.** The standard AQI scale ends at 500, but some recorded values exceed this limit, mainly due to dust storms in Mono County, California. I capped these values at 500 to prevent individual extreme days from disproportionately affecting monthly averages.

**Speed layer source.** AirNow's `/aq/data/` service provides hourly readings from monitoring stations across the US in a single request using a bounding box, returning approximately 2,200 readings per hour. *Not taken:* the current observation by ZIP code service, which would require thousands of requests per hour and exceed the API limit of 500 requests. The feeder also filters out readings from outside the US, such as Canada and Mexico, and readings with missing values (-999).

**Fetching two hours, and skipping repeats.** AirNow publishes hourly readings with a delay, and some observations arrive late. To account for this, the feeder retrieves the last two complete hours of readings during each request, which means most readings are received twice. The Spark Streaming job checks `harshinij_aq_latest` and only counts a reading if it is newer than the last counted reading for that site and pollutant. Approximately half of each catch-up batch consists of duplicates that are skipped, as expected. The TLA+ model confirmed that keying messages by site and sending them in chronological order are necessary for this duplicate detection approach to work correctly under the modeled conditions.

**Local time.** The EPA hourly datasets use local standard time, while AirNow reports timestamps in UTC. The feeder converts UTC timestamps using the standard-time offset of each state. *Limitation:* for states spanning multiple time zones, such as Indiana, Kentucky, Tennessee, and Texas, the conversion uses the time zone covering most of the state.

**Monthly view is batch-only.** A day's AQI is determined by its worst air quality conditions, so the final daily AQI is not available until the day ends. EPA's validated daily values also become available months later. Therefore, the speed layer updates only the hourly view and the latest readings table, while the monthly view is maintained by the batch layer.

**Running the speed layer.** The feeder is lightweight, making only one API request per hour, and runs in the background. I chose to run the Spark Streaming job on demand rather than continuously to avoid occupying resources on the shared cluster. Kafka retains the incoming readings between runs. Each run resumes from the last committed Kafka offset and processes the accumulated readings, with duplicate detection handling overlapping observations. The job runs with `--master local[2]` because processing a few thousand readings per hour does not require YARN.

**Orchestration.** The three components run on different schedules. The batch layer runs as a one-time sequence of scripts that download the data, ingest it into HDFS, create clean tables, generate batch views, and load them into HBase. This process can be repeated when EPA publishes data for a new year. The feeder runs continuously in the background using its own hourly timer, while the Spark Streaming job runs on demand. Kafka retains the readings between runs, and the Spark job resumes from its last committed offsets. *Not taken:* using a scheduler such as cron or Airflow. In a production environment, I would run the feeder as a service, schedule the Spark Streaming job, and automate the yearly rebuilding of batch views. However, for this project, I kept job execution manual where possible to avoid consuming unnecessary resources on the shared class cluster.

**Missing monitors.** Only 636 counties have hourly PM2.5 monitors, and 834 counties have ozone monitors. Instead of displaying an empty column without explanation, the application displays a message such as "No hourly PM2.5 monitor in this county." This helps users distinguish missing monitoring data from an application error.

**Web app.** I based the application on my Week 6 weather delays by route web application. I removed components that were not needed for this project, including the flight lookup and the weather reporting form, along with its login functionality and Kafka producer. The Lambda function restricts read access to the four air quality serving tables.

**Forecast.** I used logistic regression with the month and today's AQI as features. The model is tested on a later year than the training period to evaluate its performance on unseen future data. *Not taken:* including yesterday's AQI and the county as additional features, which might improve accuracy over the persistence baseline by one or two percentage points. I also did not integrate the forecast into the web application using the current live AQI.

**Other paths not taken:** adding a month filter to compare a particular month across multiple years and implementing NowCast AQI. AirNow.gov uses NowCast, which calculates AQI using a weighted average of readings over several hours. As a result, its displayed AQI values may differ slightly from the hourly AQI values shown in this application.

---

## 4. Where things are
 
**On the cluster** (`ec2-18-222-123-32.us-east-2.compute.amazonaws.com`):
 
| What | Where |
|---|---|
| Raw EPA CSV | HDFS `/tmp/harshinij/airquality/{sites,daily_aqi,hourly_pm25,hourly_ozone}` |
| Original EPA zip files | HDFS `/tmp/harshinij/airquality/zips` |
| Hive tables | `harshinij_aq_*` (database `default`) |
| HBase tables | `harshinij_aq_counties`, `harshinij_aq_county_month`, `harshinij_aq_county_hour`, `harshinij_aq_latest` |
| Kafka topic | `airquality_harshinij` |
| Scripts | `/home/hadoop/harshinij/airquality/` |
| Jars | `/home/hadoop/harshinij/target/uber-Kafka_airquality-1.0-SNAPSHOT.jar`, `uber-speedlayer_airquality-1.0-SNAPSHOT.jar` |
| Forecast script | `/home/hadoop/harshinij/aq_forecast.scala` |
| Feeder log | `/home/hadoop/harshinij/feeder.log` |
 
**On AWS:** the CloudFormation stack `student-harshinij-air-quality` (us-east-2), serving https://d31seoxh32a0ao.cloudfront.net.
 
---

## 5. How to run
 
### Batch layer (one time)
```
cd ~/harshinij/airquality
bash getAirQuality.sh                  # downloads into airQualityData/
cd airQualityData && bash ../ingestAirQuality.sh && cd ..
beeline -u jdbc:hive2://localhost:10000/default -n hadoop -f createAirQualityTables.hql
beeline -u jdbc:hive2://localhost:10000/default -n hadoop -f createAirQualityViews.hql
```
 
### Speed layer
```
# HBase table for the latest readings (one time)
echo "create 'harshinij_aq_latest', 'now'" | hbase shell -n
 
# Kafka topic (one time)
kafka-topics.sh --bootstrap-server $BS --command-config ~/client.properties \
  --create --topic airquality_harshinij --partitions 3 --replication-factor 3
 
# Feeder: runs in the background, hourly. The AirNow key is read from the
# environment and typed in without echo, so it is never stored in a file.
read -s AIRNOW_API_KEY; export AIRNOW_API_KEY
cd ~/harshinij/target
nohup /usr/lib/jvm/java-17-amazon-corretto.aarch64/bin/java \
  -cp uber-Kafka_airquality-1.0-SNAPSHOT.jar org.example.StreamAirQualityIntoKafka $BS \
  > ~/harshinij/feeder.log 2>&1 &
 
# Spark Streaming: run when needed; stop with Ctrl+C after the "Batch:" line
spark-submit --master local[2] \
  --driver-class-path /etc/hbase/conf:uber-speedlayer_airquality-1.0-SNAPSHOT.jar \
  --class StreamAirQuality uber-speedlayer_airquality-1.0-SNAPSHOT.jar $BS
```
 
### Forecast
```
spark-shell
:load /home/hadoop/harshinij/aq_forecast.scala
```
 
### Web app (from the `web/air-quality` folder, on a laptop with AWS credentials)
```
cd api && npm install && npm test      # 17 tests
cd ..
HBASE_REST_URL=http://ip-172-31-28-224.us-east-2.compute.internal:8070 infra/deploy.sh air-quality
infra/deploy-site.sh air-quality
```
`HBASE_REST_URL` points the API at the current cluster's HBase REST server.
 
### TLA+ model
Open `tla/speed_layer.tla` in VS Code with the TLA+ extension, then run "TLA+: Parse module" and "TLA+: Check model with TLC".
 
---
 
## 6. Repository layout

| Folder | Contents |
|---|---|
| `screenshots/` | App screenshots |
| `batch/` | `checkSizes.sh`, `getAirQuality.sh`, `ingestAirQuality.sh`, `createAirQualityTables.hql`, `createAirQualityViews.hql` |
| `speed/Kafka_airquality/` | Feeder (Java): `pom.xml`, `src/` |
| `speed/speedlayer_airquality/` | Spark Streaming job (Scala): `pom.xml`, `src/` |
| `ml/` | `aq_forecast.scala`, the Spark ML forecast |
| `tla/` | `speed_layer.tla`, `speed_layer.cfg` |
| `web/air-quality/` | Web app: `api/`, `client/`, `infra/` |
 
The datasets and JAR files are not included in the repository. Their locations on the cluster are listed in Section 4. The JAR files can be rebuilt from the `speed/` directory using `mvn package`.

---
 
## 7. Project checklist
 
Where each part of the project is covered, in this README and in the video.
 
| Topic | README | Code |
|---|---|---|
| App in action, all features | 1 | `web/air-quality/client/src/airquality/AirQualityApp.jsx` |
| Ingestion to real-time update in the app | 2.2, 5 (Speed layer) | `speed/` |
| Batch update | 2.1, 5 (Batch layer) | `batch/createAirQualityViews.hql` |
| Data storage | 2.1 (HDFS, ORC tables), 2.2 (HBase tables) | `batch/createAirQualityTables.hql` |
| ETL: ingestion, cleaning, transformation | 2.1 | `batch/ingestAirQuality.sh`, `batch/createAirQualityTables.hql` |
| Queries with joins | 2.4 (each county-day joined to the next day) | `ml/aq_forecast.scala` |
| Meaningful transformations | 2.1 (monthly category counts, hourly totals, AQI cap), 2.2 (unit and time zone conversion) | `batch/createAirQualityViews.hql`, `speed/Kafka_airquality/.../KafkaAirQualityRecord.java` |
| Serving layer | 2.3 | `web/air-quality/api/`, `web/air-quality/client/` |
| Speed layer | 2.2 | `speed/Kafka_airquality/`, `speed/speedlayer_airquality/` |
| Machine learning | 2.4 | `ml/aq_forecast.scala` |
| Improvements and optimization | 3 (ORC, totals, row keys, duplicate check, on-demand Spark), 2.5 (TLA+ fix) | |
| Deployment | 2.3, 5 (Web app) | `web/air-quality/infra/` |
| Orchestration | 3 (Orchestration) | |
| Design reasoning and paths not taken | 3 | |
 