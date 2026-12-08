# Downloads EPA AirData pre-generated files (https://aqs.epa.gov/aqsweb/airdata/)
#   aqs_sites                  monitoring sites: location, state, county
#   daily_aqi_by_county_YYYY   daily AQI for every county
#   hourly_88101_YYYY          hourly PM2.5 at every monitor
#   hourly_44201_YYYY          hourly ozone at every monitor
first=2015
last=2024
mkdir airQualityData
cd airQualityData
wget https://aqs.epa.gov/aqsweb/airdata/aqs_sites.zip
for yr in `seq $first $last`; do
  wget https://aqs.epa.gov/aqsweb/airdata/daily_aqi_by_county_${yr}.zip
  wget https://aqs.epa.gov/aqsweb/airdata/hourly_88101_${yr}.zip
  wget https://aqs.epa.gov/aqsweb/airdata/hourly_44201_${yr}.zip
done
