package org.example;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

// One hourly reading at one monitoring site, as returned by the AirNow /aq/data/ web service, e.g.
// {"Latitude":41.965,"Longitude":-87.8761,"UTC":"2026-11-25T03:00","Parameter":"PM2.5","Unit":"UG/M3",
//  "Value":3.4,"AQI":19,"Category":1,"SiteName":"SCHILPRK","AgencyName":"Illinois EPA",
//  "FullAQSCode":"170313103","IntlAQSCode":"840170313103"}
@JsonIgnoreProperties(ignoreUnknown = true)
public class AirNowReading {
    @JsonProperty("Latitude")
    private Double latitude;
    @JsonProperty("Longitude")
    private Double longitude;
    @JsonProperty("UTC")
    private String utc;
    @JsonProperty("Parameter")
    private String parameter;
    @JsonProperty("Unit")
    private String unit;
    @JsonProperty("Value")
    private Double value;
    @JsonProperty("AQI")
    private Integer aqi;
    @JsonProperty("Category")
    private Integer category;
    @JsonProperty("SiteName")
    private String siteName;
    @JsonProperty("IntlAQSCode")
    private String intlAqsCode;

    public Double getLatitude() { return latitude; }
    public Double getLongitude() { return longitude; }
    public String getUtc() { return utc; }
    public String getParameter() { return parameter; }
    public String getUnit() { return unit; }
    public Double getValue() { return value; }
    public Integer getAqi() { return aqi; }
    public Integer getCategory() { return category; }
    public String getSiteName() { return siteName; }
    public String getIntlAqsCode() { return intlAqsCode; }
}
