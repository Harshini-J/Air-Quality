# Unzips the EPA air quality files into HDFS, one folder per kind of file
# (each folder becomes one Hive external table). The header line is removed.
# Run from inside airQualityData.
base=/tmp/harshinij/airquality
hdfs dfs -mkdir -p $base/sites $base/daily_aqi $base/hourly_pm25 $base/hourly_ozone
unzip -p aqs_sites.zip | tail -n +2 | hdfs dfs -put - $base/sites/aqs_sites.csv
for name in daily_aqi_by_county_*.zip
  do unzip -p $name | tail -n +2 | hdfs dfs -put - $base/daily_aqi/${name%.zip}.csv;
done
for name in hourly_88101_*.zip
  do unzip -p $name | tail -n +2 | hdfs dfs -put - $base/hourly_pm25/${name%.zip}.csv;
done
for name in hourly_44201_*.zip
  do unzip -p $name | tail -n +2 | hdfs dfs -put - $base/hourly_ozone/${name%.zip}.csv;
done
