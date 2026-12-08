

case class AirQualityRecord(
    site: String,
    county: String,
    siteName: String,
    pollutant: String,
    utc: String,
    localHour: Int,
    value: Double,
    aqi: Int,
    category: Int)
