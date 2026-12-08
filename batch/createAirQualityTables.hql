-- Air quality project: Hive tables over the EPA files in HDFS (harshinij)
-- The files are quoted CSV with commas inside some values, so the raw tables use OpenCSVSerde,
-- which reads every column as a string. The ORC tables then keep the useful columns with proper types.

-- 1. Raw external tables (one per HDFS folder)

create external table harshinij_aq_sites_csv (
  state_code string, county_code string, site_num string, latitude string, longitude string,
  datum string, elevation string, land_use string, location_setting string,
  site_established_date string, site_closed_date string,
  met_site_state_code string, met_site_county_code string, met_site_site_number string,
  met_site_type string, met_site_distance string, met_site_direction string,
  gmt_offset string, owning_agency string, local_site_name string, address string,
  zip_code string, state_name string, county_name string, city_name string,
  cbsa_name string, tribe_name string, extraction_date string)
row format serde 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
   "separatorChar" = "\,",
   "quoteChar"     = "\""
)
STORED AS TEXTFILE
  location '/tmp/harshinij/airquality/sites';

create external table harshinij_aq_daily_aqi_csv (
  state_name string, county_name string, state_code string, county_code string,
  date_local string, aqi string, category string, defining_parameter string,
  defining_site string, number_of_sites string)
row format serde 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
   "separatorChar" = "\,",
   "quoteChar"     = "\""
)
STORED AS TEXTFILE
  location '/tmp/harshinij/airquality/daily_aqi';

create external table harshinij_aq_hourly_pm25_csv (
  state_code string, county_code string, site_num string, parameter_code string, poc string,
  latitude string, longitude string, datum string, parameter_name string,
  date_local string, time_local string, date_gmt string, time_gmt string,
  sample_measurement string, units_of_measure string, mdl string, uncertainty string,
  qualifier string, method_type string, method_code string, method_name string,
  state_name string, county_name string, date_of_last_change string)
row format serde 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
   "separatorChar" = "\,",
   "quoteChar"     = "\""
)
STORED AS TEXTFILE
  location '/tmp/harshinij/airquality/hourly_pm25';

create external table harshinij_aq_hourly_ozone_csv (
  state_code string, county_code string, site_num string, parameter_code string, poc string,
  latitude string, longitude string, datum string, parameter_name string,
  date_local string, time_local string, date_gmt string, time_gmt string,
  sample_measurement string, units_of_measure string, mdl string, uncertainty string,
  qualifier string, method_type string, method_code string, method_name string,
  state_name string, county_name string, date_of_last_change string)
row format serde 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
   "separatorChar" = "\,",
   "quoteChar"     = "\""
)
STORED AS TEXTFILE
  location '/tmp/harshinij/airquality/hourly_ozone';

-- 2. Clean ORC tables with proper types

create table harshinij_aq_sites stored as orc as
select state_code, county_code, site_num,
       cast(latitude as double) as latitude, cast(longitude as double) as longitude,
       state_name, county_name, city_name, cbsa_name
from harshinij_aq_sites_csv;

create table harshinij_aq_daily_aqi stored as orc as
select state_code, county_code, state_name, county_name,
       date_local,
       cast(substr(date_local, 1, 4) as smallint) as year,
       cast(substr(date_local, 6, 2) as tinyint) as month,
       cast(aqi as int) as aqi,
       category, defining_parameter,
       cast(number_of_sites as int) as number_of_sites
from harshinij_aq_daily_aqi_csv;

-- PM2.5 and ozone together: one row per site, pollutant and hour
create table harshinij_aq_hourly stored as orc as
select state_code, county_code, site_num, state_name, county_name,
       'PM2.5' as pollutant,
       date_local,
       cast(substr(date_local, 1, 4) as smallint) as year,
       cast(substr(date_local, 6, 2) as tinyint) as month,
       cast(substr(time_local, 1, 2) as tinyint) as hour,
       cast(sample_measurement as double) as value,
       units_of_measure
from harshinij_aq_hourly_pm25_csv
union all
select state_code, county_code, site_num, state_name, county_name,
       'Ozone' as pollutant,
       date_local,
       cast(substr(date_local, 1, 4) as smallint) as year,
       cast(substr(date_local, 6, 2) as tinyint) as month,
       cast(substr(time_local, 1, 2) as tinyint) as hour,
       cast(sample_measurement as double) as value,
       units_of_measure
from harshinij_aq_hourly_ozone_csv;
