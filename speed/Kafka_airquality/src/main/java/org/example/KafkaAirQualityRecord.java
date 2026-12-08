package org.example;

import java.time.LocalDateTime;
import java.util.Map;

// The message we put in the airquality_harshinij topic. Keys and units match the batch tables:
//   county    = state code + county code, e.g. 17031
//   site      = state code + county code + site number, e.g. 170313103
//   pollutant = PM25 or OZONE
//   localHour = hour of day in local standard time, like Time Local in the EPA hourly files
//   value     = PM2.5 in micrograms/cubic meter, ozone in ppm
public class KafkaAirQualityRecord {
    // Standard-time UTC offset of each state (by state code). States that span two time zones
    // use the zone most of their monitors are in.
    private static final Map<String, Integer> UTC_OFFSET = Map.ofEntries(
            Map.entry("01", -6), Map.entry("02", -9), Map.entry("04", -7), Map.entry("05", -6),
            Map.entry("06", -8), Map.entry("08", -7), Map.entry("09", -5), Map.entry("10", -5),
            Map.entry("11", -5), Map.entry("12", -5), Map.entry("13", -5), Map.entry("15", -10),
            Map.entry("16", -7), Map.entry("17", -6), Map.entry("18", -5), Map.entry("19", -6),
            Map.entry("20", -6), Map.entry("21", -5), Map.entry("22", -6), Map.entry("23", -5),
            Map.entry("24", -5), Map.entry("25", -5), Map.entry("26", -5), Map.entry("27", -6),
            Map.entry("28", -6), Map.entry("29", -6), Map.entry("30", -7), Map.entry("31", -6),
            Map.entry("32", -8), Map.entry("33", -5), Map.entry("34", -5), Map.entry("35", -7),
            Map.entry("36", -5), Map.entry("37", -5), Map.entry("38", -6), Map.entry("39", -5),
            Map.entry("40", -6), Map.entry("41", -8), Map.entry("42", -5), Map.entry("44", -5),
            Map.entry("45", -5), Map.entry("46", -6), Map.entry("47", -6), Map.entry("48", -6),
            Map.entry("49", -7), Map.entry("50", -5), Map.entry("51", -5), Map.entry("53", -8),
            Map.entry("54", -5), Map.entry("55", -6), Map.entry("56", -7), Map.entry("72", -4),
            Map.entry("78", -4));

    // Returns null for readings we can't use: outside the US, unknown pollutant, or missing values.
    public static KafkaAirQualityRecord from(AirNowReading r) {
        String code = r.getIntlAqsCode();
        if (code == null || code.length() != 12 || !code.startsWith("840"))
            return null;
        if (r.getValue() == null || r.getValue() < 0 || r.getAqi() == null || r.getAqi() < 0 || r.getUtc() == null)
            return null;
        String site = code.substring(3);
        Integer offset = UTC_OFFSET.get(site.substring(0, 2));
        if (offset == null)
            return null;

        KafkaAirQualityRecord k = new KafkaAirQualityRecord();
        if ("PM2.5".equals(r.getParameter())) {
            k.pollutant = "PM25";
            k.value = r.getValue();
        } else if ("OZONE".equalsIgnoreCase(r.getParameter())) {
            k.pollutant = "OZONE";
            // AirNow reports ozone in ppb; the EPA files (and our tables) use ppm
            k.value = "PPM".equalsIgnoreCase(r.getUnit()) ? r.getValue() : r.getValue() / 1000;
        } else {
            return null;
        }
        k.site = site;
        k.county = site.substring(0, 5);
        k.siteName = r.getSiteName();
        k.utc = r.getUtc();
        k.localHour = LocalDateTime.parse(r.getUtc()).plusHours(offset).getHour();
        k.aqi = r.getAqi();
        k.category = r.getCategory();
        return k;
    }

    public String getSite() { return site; }
    public String getCounty() { return county; }
    public String getSiteName() { return siteName; }
    public String getPollutant() { return pollutant; }
    public String getUtc() { return utc; }
    public int getLocalHour() { return localHour; }
    public double getValue() { return value; }
    public int getAqi() { return aqi; }
    public Integer getCategory() { return category; }

    String site;
    String county;
    String siteName;
    String pollutant;
    String utc;          // hour the reading is for, e.g. 2026-11-25T03:00
    int localHour;
    double value;
    int aqi;
    Integer category;    // 1 Good ... 6 Hazardous
}
