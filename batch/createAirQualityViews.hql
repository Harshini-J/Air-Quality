-- Air quality project: batch views and serving tables (harshinij)
-- Totals are stored instead of averages, so new readings can later be added to them.
-- AQI values above 500 (the top of the AQI scale) are capped at 500 in the totals.

-- 1. County lookup: state and county names for each pair of codes

create table harshinij_aq_counties stored as orc as
select distinct state_code, county_code, state_name, county_name
from harshinij_aq_daily_aqi;

-- 2. County by month, from the daily AQI

create table harshinij_aq_county_month stored as orc as
select state_code, county_code, state_name, county_name, year, month,
       count(1) as days,
       sum(least(aqi, 500)) as aqi_total,
       sum(if(category = 'Good', 1, 0)) as good_days,
       sum(if(category = 'Moderate', 1, 0)) as moderate_days,
       sum(if(category = 'Unhealthy for Sensitive Groups', 1, 0)) as usg_days,
       sum(if(category = 'Unhealthy', 1, 0)) as unhealthy_days,
       sum(if(category = 'Very Unhealthy', 1, 0)) as very_unhealthy_days,
       sum(if(category = 'Hazardous', 1, 0)) as hazardous_days
from harshinij_aq_daily_aqi
group by state_code, county_code, state_name, county_name, year, month;

-- 3. County by pollutant and hour of day, from the hourly readings
--    value_total_milli = total of the readings x 1000, so it can be stored as a whole number
--    (ozone in ppm x 1000 = ppb; PM2.5 in micrograms/cubic meter x 1000)

create table harshinij_aq_county_hour stored as orc as
select state_code, county_code, pollutant, hour,
       count(1) as readings,
       cast(round(sum(value) * 1000) as bigint) as value_total_milli
from harshinij_aq_hourly
group by state_code, county_code, pollutant, hour;

-- 4. HBase serving tables (create them first in the HBase shell):
--   create 'harshinij_aq_counties', 'info'
--   create 'harshinij_aq_county_month', 'aqi'
--   create 'harshinij_aq_county_hour', 'reading'

-- Row key: state code + county code, e.g. 17031 (Cook County, Illinois)
create external table harshinij_aq_counties_hbase (
  county_key string, state_name string, county_name string)
STORED BY 'org.apache.hadoop.hive.hbase.HBaseStorageHandler'
WITH SERDEPROPERTIES ('hbase.columns.mapping' = ':key,info:state_name,info:county_name')
TBLPROPERTIES ('hbase.table.name' = 'harshinij_aq_counties');

insert overwrite table harshinij_aq_counties_hbase
select concat(state_code, county_code), state_name, county_name
from harshinij_aq_counties;

-- Row key: state code + county code + year + month, e.g. 17031202407 (Cook County, July 2024)
create external table harshinij_aq_county_month_hbase (
  county_month string,
  days bigint, aqi_total bigint,
  good_days bigint, moderate_days bigint, usg_days bigint,
  unhealthy_days bigint, very_unhealthy_days bigint, hazardous_days bigint)
STORED BY 'org.apache.hadoop.hive.hbase.HBaseStorageHandler'
WITH SERDEPROPERTIES ('hbase.columns.mapping' =
':key,aqi:days#b,aqi:aqi_total#b,aqi:good_days#b,aqi:moderate_days#b,aqi:usg_days#b,aqi:unhealthy_days#b,aqi:very_unhealthy_days#b,aqi:hazardous_days#b')
TBLPROPERTIES ('hbase.table.name' = 'harshinij_aq_county_month');

insert overwrite table harshinij_aq_county_month_hbase
select concat(state_code, county_code, cast(year as string), lpad(cast(month as string), 2, '0')),
       days, aqi_total, good_days, moderate_days, usg_days,
       unhealthy_days, very_unhealthy_days, hazardous_days
from harshinij_aq_county_month;

-- Row key: state code + county code + pollutant + hour, e.g. 17031PM2507 (Cook County, PM2.5, 7 AM)
create external table harshinij_aq_county_hour_hbase (
  county_pollutant_hour string,
  readings bigint, value_total_milli bigint)
STORED BY 'org.apache.hadoop.hive.hbase.HBaseStorageHandler'
WITH SERDEPROPERTIES ('hbase.columns.mapping' =
':key,reading:readings#b,reading:value_total_milli#b')
TBLPROPERTIES ('hbase.table.name' = 'harshinij_aq_county_hour');

insert overwrite table harshinij_aq_county_hour_hbase
select concat(state_code, county_code, if(pollutant = 'PM2.5', 'PM25', 'OZONE'),
              lpad(cast(hour as string), 2, '0')),
       readings, value_total_milli
from harshinij_aq_county_hour;
