package com.vikas

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession

object WordCount {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession
      .builder()
      //.master("local[*]")
      .appName("WordCountExample")
      .getOrCreate()

    val filePath = args(0).trim

    val lines = spark.sparkContext.textFile(filePath)

    val wordCounts = transform(lines)

    // println("foreach over collect will output in same order of textfile")
    import java.time.LocalDateTime
    import java.time.format.DateTimeFormatter
    val currdate: String = DateTimeFormatter.ofPattern("yyyyMMdd_HHmm").format(LocalDateTime.now)
    val outputDir = args(1).trim+currdate

    wordCounts.coalesce(1).saveAsTextFile(outputDir)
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
