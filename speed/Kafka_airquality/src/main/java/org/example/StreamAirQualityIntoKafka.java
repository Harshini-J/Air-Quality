package org.example;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Properties;
import java.util.Timer;
import java.util.TimerTask;

import javax.ws.rs.client.Client;
import javax.ws.rs.client.ClientBuilder;
import javax.ws.rs.client.Invocation;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.glassfish.jersey.jackson.JacksonFeature;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;


// Streams the latest hourly PM2.5 and ozone readings for the whole US from AirNow
// (https://www.airnowapi.org) into the airquality_harshinij topic, once an hour.
// The AirNow API key is read from the AIRNOW_API_KEY environment variable.
public class StreamAirQualityIntoKafka {
    static class Task extends TimerTask {
        private Client client;
        private final String apiKey;
        // Covers the 50 states, DC and Puerto Rico. Readings from Canada and Mexico are dropped later.
        private static final String BBOX = "-161,18,-66,72";
        private static final DateTimeFormatter HOUR = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH");

        // Asks for the last two full hours: readings for an hour keep arriving for a while after it
        // ends. The speed layer skips any reading it has already counted.
        public AirNowReading[] getLatestReadings() {
            ZonedDateTime now = ZonedDateTime.now(ZoneOffset.UTC).truncatedTo(ChronoUnit.HOURS);
            Invocation.Builder bldr
                    = client.target("https://www.airnowapi.org/aq/data/")
                    .queryParam("startDate", now.minusHours(2).format(HOUR))
                    .queryParam("endDate", now.minusHours(1).format(HOUR))
                    .queryParam("parameters", "OZONE,PM25")
                    .queryParam("BBOX", BBOX)
                    .queryParam("dataType", "B")
                    .queryParam("format", "application/json")
                    .queryParam("verbose", "1")
                    .queryParam("monitorType", "0")
                    .queryParam("includerawconcentrations", "0")
                    .queryParam("API_KEY", apiKey)
                    .request("application/json");
            try {
                return bldr.get(AirNowReading[].class);
            } catch (Exception e) {
                System.err.println(e.getMessage());
            }
            return null;  // Sometimes the web service fails due to network problems. Just let it try again
        }


        Properties props = new Properties();
        String TOPIC = "airquality_harshinij";
        KafkaProducer<String, String> producer;

        public Task(String apiKey) {
            this.apiKey = apiKey;
            client = ClientBuilder.newClient();
            client.register(JacksonFeature.class);
            props.put("bootstrap.servers", bootstrapServers);
            props.put("acks", "all");
            props.put("retries", 0);
            props.put("batch.size", 16384);
            props.put("linger.ms", 1);
            props.put("buffer.memory", 33554432);
            props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
            props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
            props.put("security.protocol", "SASL_SSL");
            // MSK IAM authentication uses the AWS credentials of the machine we run on (e.g., the EMR instance role)
            props.put("sasl.mechanism", "AWS_MSK_IAM");
            props.put("sasl.jaas.config", "software.amazon.msk.auth.iam.IAMLoginModule required;");
            props.put("sasl.client.callback.handler.class", "software.amazon.msk.auth.iam.IAMClientCallbackHandler");

            producer = new KafkaProducer<>(props);
        }

        @Override
        public void run() {
            ObjectMapper mapper = new ObjectMapper();
            System.out.println("running");
            AirNowReading[] readings = getLatestReadings();
            // Skip this hour if the web service had no data. An exception here would stop the Timer.
            if (readings == null)
                return;
            // Oldest hour first, so each site's readings reach Kafka in order. The speed layer
            // skips a reading older than the last one it counted for that site.
            Arrays.sort(readings, Comparator.comparing(AirNowReading::getUtc,
                    Comparator.nullsFirst(Comparator.naturalOrder())));
            int sent = 0;
            for (AirNowReading reading : readings) {
                KafkaAirQualityRecord kaqr = KafkaAirQualityRecord.from(reading);
                if (kaqr == null)
                    continue;
                try {
                    // Keyed by site, so all readings from one site stay in order in one partition
                    ProducerRecord<String, String> data = new ProducerRecord<String, String>
                            (TOPIC, kaqr.getSite(), mapper.writeValueAsString(kaqr));
                    producer.send(data, (recordMetadata, exception) -> {
                        if (exception != null) {
                            System.err.println("An error occurred");
                            exception.printStackTrace(System.err);
                        }
                    });
                    sent++;
                } catch (JsonProcessingException e) {
                    e.printStackTrace();
                }
            }
            producer.flush();
            System.out.println("Sent " + sent + " of " + readings.length + " readings to " + TOPIC);
        }

    }

    static String bootstrapServers = new String("localhost:9092");

    public static void main(String[] args) {
        if (args.length > 0)  // This lets us run on the cluster with a different kafka
            bootstrapServers = args[0];
        String apiKey = System.getenv("AIRNOW_API_KEY");
        if (apiKey == null || apiKey.isEmpty()) {
            System.err.println("Set the AIRNOW_API_KEY environment variable first.");
            System.exit(1);
        }
        Timer timer = new Timer();
        timer.scheduleAtFixedRate(new Task(apiKey), 0, 60*60*1000);
    }
}
