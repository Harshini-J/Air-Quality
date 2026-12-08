import org.apache.spark.sql.Row
import org.apache.spark.sql.functions._
import org.apache.spark.sql.SparkSession
import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.classification.LogisticRegression
import org.apache.spark.ml.feature.{OneHotEncoder, VectorAssembler}

case class Day(month: Double, aqi: Double)
case class LabeledDay(year: Int, month: Double, aqi: Double, label: Double)

// Pair each county's day with the same county's next day, from our harshinij_aq_daily_aqi Hive table.
// AQI is capped at 500, as in the batch views.
val days = spark.sql("""select t.year, t.month, least(t.aqi, 500) as aqi_today, n.aqi as aqi_tomorrow
  from harshinij_aq_daily_aqi t join harshinij_aq_daily_aqi n
    on n.state_code = t.state_code and n.county_code = t.county_code
   and n.date_local = cast(date_add(to_date(t.date_local), 1) as string)
  where t.aqi is not null and n.aqi is not null""")

days.take(5)

// Create labeled days. The label is 1.0 if tomorrow's AQI is above 50 (Moderate or worse), 0.0 otherwise.
val labeledDays = days.rdd.flatMap { row =>
  scala.util.Try {
    val year = row.getShort(0).toInt
    val month = row.getByte(1).toDouble
    val aqi = row.getInt(2).toDouble
    val label = if (row.getInt(3) > 50) 1.0 else 0.0
    LabeledDay(year, month, aqi, label)
  }.toOption   // skip any row that can't be read
}.cache()

// Train on 2015-2023 and test on 2024, so the model is checked on a year it has not seen.
val trainingData = labeledDays.filter(_.year <= 2023)
val testDays = labeledDays.filter(_.year == 2024)

// Configure an ML pipeline, which consists of three stages: encoder, assembler, and lr.
val encoder = new OneHotEncoder(). // Treats the month as a category (season), not an amount
  setInputCols(Array("month")).
  setOutputCols(Array("monthVec"))
val assembler = new VectorAssembler(). // Combines the features into one vector
  setInputCols(Array("monthVec", "aqi")).
  setOutputCol("features")
val lr = new LogisticRegression() // LogisticRegression uses inputCol "features" by default.
val pipeline = new Pipeline().setStages(Array(encoder, assembler, lr))

// Fit the pipeline to the training days.
val model = pipeline.fit(spark.createDataFrame(trainingData))

// Check the model on the 2024 days.
val tested = model.transform(spark.createDataFrame(testDays))
val total = tested.count().toDouble
val correct = tested.filter(col("label") === col("prediction")).count()
val moderateShare = tested.filter(col("label") === 1.0).count() / total
println(s"Test days (2024): ${total.toLong}, next day Moderate or worse: ${moderateShare}")
println(s"Accuracy on test days: ${correct / total}")

// Compare with simply guessing that tomorrow is like today.
val sameAsToday = testDays.filter(d => (d.aqi > 50) == (d.label == 1.0)).count()
println(s"Accuracy of 'tomorrow is like today': ${sameAsToday / total}")

// Make a prediction: it is December and Cook County's live AQI today is 38 (Good).
// Will tomorrow's AQI be above 50 (Moderate or worse)?
val testData = sc.parallelize(Seq(
  Day(12.0, 38.0)   // month 12 = December, today's AQI = 38 (Cook County, live)
))
val predictions = model.transform(spark.createDataFrame(testData)).
  select("month", "aqi", "probability", "prediction").collect()
predictions.foreach(println)
val chance = predictions(0).getAs[org.apache.spark.ml.linalg.Vector](2)(1)
println(s"December, AQI 38 today: chance tomorrow is Moderate or worse = ${chance}")
println(s"Prediction (1.0 = Moderate or worse, 0.0 = Good): ${predictions(0).getDouble(3)}")