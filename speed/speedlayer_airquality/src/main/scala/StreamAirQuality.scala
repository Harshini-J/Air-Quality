import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.spark.SparkConf
import org.apache.spark.streaming._
import org.apache.spark.streaming.kafka010.ConsumerStrategies.Subscribe
import org.apache.spark.streaming.kafka010.LocationStrategies.PreferConsistent
import org.apache.spark.streaming.kafka010._
import com.fasterxml.jackson.databind.{ DeserializationFeature, ObjectMapper }
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.hbase.TableName
import org.apache.hadoop.hbase.HBaseConfiguration
import org.apache.hadoop.hbase.client.ConnectionFactory
import org.apache.hadoop.hbase.client.Get
import org.apache.hadoop.hbase.client.Increment
import org.apache.hadoop.hbase.client.Put
import org.apache.hadoop.hbase.util.Bytes

object StreamAirQuality {
  val mapper = new ObjectMapper()
  mapper.registerModule(DefaultScalaModule)
  mapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
  val hbaseConf: Configuration = HBaseConfiguration.create()

  val hbaseConnection = ConnectionFactory.createConnection(hbaseConf)
  // Batch view of readings by county, pollutant and hour, which the speed layer adds to
  val countyHour = hbaseConnection.getTable(TableName.valueOf("harshinij_aq_county_hour"))
  // Latest reading at each site, e.g. key 170313103PM25
  val latest = hbaseConnection.getTable(TableName.valueOf("harshinij_aq_latest"))

  val now = Bytes.toBytes("now")
  val reading = Bytes.toBytes("reading")

  // The hour of the last reading we counted for this site and pollutant, if any
  def getLatestUtc(latestKey: String): Option[String] = {
    val result = latest.get(new Get(Bytes.toBytes(latestKey)))
    if (result.isEmpty())
      None
    else
      Option(result.getValue(now, Bytes.toBytes("utc"))).map(b => Bytes.toString(b))
  }

  def updateSpeedLayer(aqr: AirQualityRecord): String = {
    val latestKey = aqr.site + aqr.pollutant
    // The feeder asks for the last two hours every hour, so most readings arrive twice.
    // Count each one only once: skip it unless it is newer than the last one counted.
    val latestUtc = getLatestUtc(latestKey)
    if (latestUtc.isDefined && latestUtc.get >= aqr.utc)
      return "Already counted " + latestKey + " at " + aqr.utc

    // Same row key and units as the batch view: 17031PM2507, value x 1000
    val inc = new Increment(Bytes.toBytes(aqr.county + aqr.pollutant + f"${aqr.localHour}%02d"))
    inc.addColumn(reading, Bytes.toBytes("readings"), 1)
    inc.addColumn(reading, Bytes.toBytes("value_total_milli"), Math.round(aqr.value * 1000))
    countyHour.increment(inc)

    val put = new Put(Bytes.toBytes(latestKey))
    put.addColumn(now, Bytes.toBytes("site_name"), Bytes.toBytes(Option(aqr.siteName).getOrElse("")))
    put.addColumn(now, Bytes.toBytes("utc"), Bytes.toBytes(aqr.utc))
    put.addColumn(now, Bytes.toBytes("aqi"), Bytes.toBytes(aqr.aqi.toString))
    put.addColumn(now, Bytes.toBytes("value"), Bytes.toBytes(aqr.value.toString))
    latest.put(put)
    return "Updated speed layer for " + latestKey + " at " + aqr.utc
  }

  def main(args: Array[String]) {
    if (args.length < 1) {
      System.err.println(s"""
        |Usage: StreamAirQuality <brokers>
        |  <brokers> is a list of one or more Kafka brokers
        |
        """.stripMargin)
      System.exit(1)
    }

    val Array(brokers) = args

    // Create context with 2 second batch interval
    val sparkConf = new SparkConf().setAppName("StreamAirQuality")
    val ssc = new StreamingContext(sparkConf, Seconds(2))

    // Create direct kafka stream with brokers and topics
    val topicsSet = Set("airquality_harshinij")
    val kafkaParams = Map[String, Object](
      "bootstrap.servers" -> brokers,
      "key.deserializer" -> classOf[StringDeserializer],
      "value.deserializer" -> classOf[StringDeserializer],
      "group.id" -> "harshinij_airquality",
      // Start from the oldest message if this group has no position yet; repeats are skipped above
      "auto.offset.reset" -> "earliest",
      "enable.auto.commit" -> (false: java.lang.Boolean),
      "security.protocol" -> "SASL_SSL",
      // MSK IAM authentication uses the AWS credentials of the machine we run on (e.g., the EMR instance role)
      "sasl.mechanism" -> "AWS_MSK_IAM",
      "sasl.jaas.config" -> "software.amazon.msk.auth.iam.IAMLoginModule required;",
      "sasl.client.callback.handler.class" -> "software.amazon.msk.auth.iam.IAMClientCallbackHandler"
    )
    val stream = KafkaUtils.createDirectStream[String, String](
      ssc, PreferConsistent,
      Subscribe[String, String](topicsSet, kafkaParams)
    )

    // Process every message in each batch. (print() alone would only run the first few,
    // since Spark computes just what it needs to show.)
    stream.foreachRDD { rdd =>
      val offsetRanges = rdd.asInstanceOf[HasOffsetRanges].offsetRanges
      val results = rdd.map(_.value)
        .map(rec => mapper.readValue(rec, classOf[AirQualityRecord]))
        .map(updateSpeedLayer)
        .collect()
      if (results.nonEmpty) {
        val updated = results.count(_.startsWith("Updated"))
        println(s"Batch: ${results.length} readings, $updated added to HBase, ${results.length - updated} already counted")
        results.take(5).foreach(println)
      }
      // Remember how far we got, so the next run starts after these messages
      stream.asInstanceOf[CanCommitOffsets].commitAsync(offsetRanges)
    }

    // Start the computation
    ssc.start()
    ssc.awaitTermination()
  }
}