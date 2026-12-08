# Shows whether each EPA file exists (200) and its size in bytes, before downloading
for f in aqs_sites daily_aqi_by_county_2024 hourly_88101_2024 hourly_44201_2024 hourly_88101_2015 hourly_44201_2015; do
  echo -n "$f: "
  curl -sI https://aqs.epa.gov/aqsweb/airdata/$f.zip | grep -iE "^HTTP|content-length" | tr '\r\n' '  '
  echo
done
