package com.vikas

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession
import org.apache.logging.log4j.Logger
import org.apache.logging.log4j.LogManager
import org.apache.logging.log4j.core.config.LoggerConfig
import org.apache.logging.log4j.core.config.Configurator
import org.apache.spark.internal.Logging

object WordCount extends Logging {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("WordCountExample").getOrCreate()
    // val filePath = "src/main/resources/sample.txt"

    val filePath = args(0).trim

    WordCount.log.warn("Vikas: reading files")
    //logWarn("reading files") 
    val lines = spark.sparkContext.textFile(filePath)

    MyCustomLogger.log.warn("transforming lines")
    val wordCounts = transform(lines)

    // println("foreach over collect will output in same order of textfile")
    import java.time.LocalDateTime
    import java.time.format.DateTimeFormatter
    val currdate: String = DateTimeFormatter.ofPattern("yyyyMMdd_HHmm").format(LocalDateTime.now)
    val outputDir = args(1).trim+currdate

    MyCustomLogger.log.warn("writing output")
    wordCounts.coalesce(1).saveAsTextFile(outputDir)

    MyCustomLogger.log.warn("finished writing output")
  }

  def transform(rdd: RDD[String]): RDD[(String, Int)] = {
    rdd
    .flatMap(_.split("\\s"))    // Split on any white character
    .map(_.replaceAll(
      "[,.!?:;]", "")           // Remove punctuation and transfer to lowercase
      .trim
      .toLowerCase)
    .filter(!_.isEmpty)         // Filter out any non-words
    .map((_, 1))                // Initialize word count pairs
    .reduceByKey(_ + _)         // Finally, count words
    .sortByKey()                // and sort the word counts in a lexical order
  }
}
