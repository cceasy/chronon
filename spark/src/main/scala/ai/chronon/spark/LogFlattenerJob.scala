/*
 *    Copyright (C) 2023 The Chronon Authors.
 *
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *    you may not use this file except in compliance with the License.
 *    You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS,
 *    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *    See the License for the specific language governing permissions and
 *    limitations under the License.
 */

package ai.chronon.spark

import ai.chronon.api
import ai.chronon.api.Extensions._
import ai.chronon.api.ScalaJavaConversions._
import ai.chronon.api._
import ai.chronon.online.OnlineDerivationUtil.timeFields
import ai.chronon.online._
import ai.chronon.online.metrics._
import ai.chronon.online.serde._
import ai.chronon.spark.Extensions.{StructTypeOps, _}
import ai.chronon.spark.catalog.TableUtils
import org.apache.spark.sql.catalyst.encoders.ExpressionEncoder
import org.apache.spark.sql.catalyst.expressions.GenericRow
import org.apache.spark.sql.functions.{col, unbase64}
import org.apache.spark.sql.{DataFrame, Dataset, Row, SparkSession}
import org.slf4j.{Logger, LoggerFactory}

import scala.collection.mutable
import scala.util.{Failure, Success, Try}

/** Purpose of LogFlattenerJob is to unpack serialized Avro data from online requests and flatten each field
  * (both keys and values) into individual columns and save to an offline "flattened" log table.
  *
  * Steps:
  * 1. determine unfilled range and pull raw logs from partitioned log table
  * 2. fetch joinCodecs for all unique schema_hash present in the logs
  * 3. build a merged schema from all schema versions, which will be used as output schema
  * 4. unpack each row and adhere to the output schema
  * 5. save the schema info in the flattened log table properties (cumulatively)
  */
class LogFlattenerJob(session: SparkSession,
                      joinConf: api.Join,
                      endDate: String,
                      logTable: String,
                      schemaTable: String,
                      stepDays: Option[Int] = None)
    extends Serializable {

  @transient lazy val logger: Logger = LoggerFactory.getLogger(getClass)
  implicit val tableUtils: TableUtils = TableUtils(session)
  implicit val partitionSpec: PartitionSpec = tableUtils.partitionSpec
  private val joinTblProps: Map[String, String] = Option(joinConf.metaData.tableProperties)
    .map(_.toScala)
    .getOrElse(Map.empty[String, String])
  val metrics: Metrics.Context = Metrics.Context(Metrics.Environment.JoinLogFlatten, joinConf)

  private def getUnfilledRanges(inputTable: String, outputTable: String): Seq[PartitionRange] = {
    val joinName: String = joinConf.metaData.name

    // partition name is url encoded when we it's returned from SHOW PARTITIONS in Hive.
    // Example: `test/payments_join` will come back as `test%2Fpayments_join` when we do SHOW PARTITIONS in Hive.
    // We need to encode the join name to match so that our partition filter will work. Ideally, we stop using / in
    // our join names. `metaData.name` shouldn't have /'s since compile.py uses `.` as a separator. But when we create
    // test Join confs you're able to set MetaData name to whatever string you want including /'s unfortunately.
    val partitionName = joinName.replace("/", "%2F")
    val unfilledRangeTry = Try(
      tableUtils.unfilledRanges(
        outputTable,
        PartitionRange(null, endDate),
        Some(Seq(inputTable)),
        Map(inputTable -> Map("name" -> partitionName))
      )
    )

    val ranges = unfilledRangeTry match {
      case Failure(_: AssertionError) =>
        logger.info(s"""
             |The join name ${joinConf.metaData.name} does not have available logged data yet.
             |Please double check your logging status""".stripMargin)
        Seq()
      case Success(None) =>
        logger.info(
          s"$outputTable seems to be caught up - to either " +
            s"$inputTable(latest ${tableUtils.lastAvailablePartition(inputTable)}) or $endDate.")
        Seq()
      case Success(Some(partitionRange)) =>
        partitionRange
      case Failure(otherException) => throw otherException
    }

    if (stepDays.isEmpty) {
      ranges
    } else {
      ranges.flatMap(_.stepsByDays(stepDays.get))
    }
  }

  // remove duplicate fields and raise if two fields have the same name but different data types.
  // output order of the fields is based on the first appearance of each field in the iterable
  private def dedupeFields(fields: Iterable[StructField]): Iterable[StructField] = {
    val fieldsBuilder = mutable.LinkedHashMap[String, DataType]()
    fields.foreach { f =>
      {
        if (fieldsBuilder.contains(f.name)) {
          if (fieldsBuilder(f.name) != f.fieldType) {
            throw new Exception(
              s"Found field with same name ${f.name} but different dataTypes: ${fieldsBuilder(f.name)} vs ${f.fieldType}")
          }
        } else {
          fieldsBuilder.put(f.name, f.fieldType)
        }
      }
    }
    fieldsBuilder.map(f => StructField(f._1, f._2))
  }

  private def flattenKeyValueBytes(rawDf: Dataset[Row], schemaMap: Map[String, LoggingSchema]): DataFrame = {

    val allDataFields = dedupeFields(schemaMap.values.flatMap(_.keyFields) ++ schemaMap.values.flatMap(_.valueFields))
    // contextual features are logged twice in keys and values, where values are prefixed with ext_contextual
    // here we exclude the duplicated fields as the two are always identical
    val dataFields = allDataFields.filterNot(_.name.startsWith(Constants.ContextualPrefix))
    val metadataFields = StructField(Constants.SchemaHash, StringType) +: timeFields
    val outputSchema = StructType("", metadataFields ++ dataFields)
    val (keyBase64Idx, valueBase64Idx, tsIdx, dsIdx, schemaHashIdx) = (0, 1, 2, 3, 4)
    val outputSparkSchema = SparkConversions.fromChrononSchema(outputSchema)
    val rowEncoder = ExpressionEncoder(outputSparkSchema)
    rawDf
      .select(unbase64(col("key_base64").alias("key")),
              unbase64(col("value_base64")).alias("value"),
              col("ts_millis"),
              col("ds"),
              col(Constants.SchemaHash))
      .flatMap { row =>
        if (row.isNullAt(schemaHashIdx)) {
          // ignore older logs that do not have schema_hash info
          None
        } else {
          val joinCodec = schemaMap(row.getString(schemaHashIdx))
          val keyBytes = row.getAs[Array[Byte]](keyBase64Idx)
          val valueBytes = row.getAs[Array[Byte]](valueBase64Idx)
          val keyRow = Try(joinCodec.keyCodec.decodeRow(keyBytes))
          val valueRow = Try(joinCodec.valueCodec.decodeRow(valueBytes))

          if (keyRow.isFailure || valueRow.isFailure) {
            metrics.increment(Metrics.Name.Exception)
            None
          } else {
            val dataColumns = dataFields.map { field =>
              val keyIdxOpt = joinCodec.keyIndices.get(field)
              val valIdxOpt = joinCodec.valueIndices.get(field)
              if (keyIdxOpt.isDefined) {
                keyRow.toOption.map(_.apply(keyIdxOpt.get)).orNull
              } else if (valIdxOpt.isDefined) {
                valueRow.toOption.map(_.apply(valIdxOpt.get)).orNull
              } else {
                null
              }
            }.toArray

            val metadataColumns = Array(row.get(schemaHashIdx), row.get(tsIdx), row.get(dsIdx))
            val outputRow = metadataColumns ++ dataColumns
            val unpackedRow = SparkConversions.toSparkRow(outputRow, outputSchema).asInstanceOf[GenericRow]
            Some(unpackedRow: Row)
          }
        }
      }(rowEncoder)
      .toDF()
  }

  private def fetchSchemas(hashes: Seq[String]): Map[String, String] = {
    // A logged schema_hash may have last been published on an earlier ds than the logs referencing it
    // (e.g. a fetcher restart that publishes a new hash near a day boundary), so resolve over a bounded
    // lookback window ending at endDate rather than only the latest partition. schema_hash is an immutable
    // md5 of the schema, so any duplicates across days carry the same value and collapse harmlessly in toMap.
    val lookbackStart = tableUtils.partitionSpec.shift(endDate, -LogFlattenerJob.SchemaLookbackDays)
    session
      .table(schemaTable)
      .where(col(tableUtils.partitionColumn) >= lookbackStart)
      .where(col(tableUtils.partitionColumn) <= endDate)
      .where(col(Constants.SchemaHash).isin(hashes.toSeq: _*))
      .select(
        col(Constants.SchemaHash),
        col("schema_value_last").as("schema_value")
      )
      .collect()
      .map(row => (row.getString(0), row.getString(1)))
      .toMap
  }

  private def buildTableProperties(schemaMap: Map[String, String]): Map[String, String] = {
    def escape(str: String): String = str.replace("""\""", """\\""")
    (LogFlattenerJob.readSchemaTableProperties(tableUtils, joinConf.metaData.loggedTable) ++ schemaMap)
      .map { case (key, value) =>
        (escape(s"${Constants.SchemaHash}_$key"), escape(value))
      }
  }

  private def columnCount(): Int = {
    Try(tableUtils.getSchemaFromTable(joinConf.metaData.loggedTable).fields.length).toOption.getOrElse(0)
  }

  def buildLogTable(startDate: Option[String] = None): Unit = {
    if (!joinConf.metaData.isSetSamplePercent) {
      logger.info(s"samplePercent is unset for ${joinConf.metaData.name}. Exit.")
      return
    }
    val unfilledRanges = startDate
      .map(start => Seq(PartitionRange(start, endDate)))
      .getOrElse(getUnfilledRanges(logTable, joinConf.metaData.loggedTable))
    if (unfilledRanges.isEmpty) return
    val joinName = joinConf.metaData.name

    val start = System.currentTimeMillis()
    val columnBeforeCount = columnCount()
    val rowCounts = unfilledRanges.map { unfilled =>
      // Scope the input to the range being filled; otherwise scanDf(null, ...) reads the entire raw-log
      // history every run (re-flattening all ds and failing on any malformed schema_hash left in old
      // partitions). With --start-partition=ds --end-date=ds this reads exactly that ds.
      val rawDf = tableUtils.scanDf(null, logTable, range = Some(unfilled)).where(col("name") === joinName)
      val schemaHashes = rawDf.select(col(Constants.SchemaHash)).distinct().collect().map(_.getString(0)).toSeq
      val schemaStringsMap = fetchSchemas(schemaHashes)

      // we do not have exact joinConf at time of logging, and since it is not used during flattening, we pass in null
      val schemaMap = schemaStringsMap.mapValues(LoggingSchema.parseLoggingSchema).map(identity).toMap
      val flattenedDf = flattenKeyValueBytes(rawDf, schemaMap)

      val schemaTblProps = buildTableProperties(schemaStringsMap)
      logger.info("======= Log table schema =======")
      logger.info(flattenedDf.schema.pretty)

      flattenedDf.save(joinConf.metaData.loggedTable,
                       joinTblProps ++ schemaTblProps ++ Map(Constants.ChrononLogTable -> true.toString),
                       autoExpand = true)

      val inputRowCount = rawDf.count()
      // read from output table to avoid recomputation
      val outputRowCount = tableUtils.scanDf(null, joinConf.metaData.loggedTable, range = Some(unfilled)).count()

      (inputRowCount, outputRowCount)
    }
    val totalInputRowCount = rowCounts.map(_._1).sum
    val totalOutputRowCount = rowCounts.map(_._2).sum
    val columnAfterCount = columnCount()

    val failureCount = totalInputRowCount - totalOutputRowCount
    metrics.gauge(Metrics.Name.RowCount, totalOutputRowCount)
    metrics.gauge(Metrics.Name.FailureCount, failureCount)
    logger.info(s"Processed logs: $totalOutputRowCount rows success, $failureCount rows failed.")
    metrics.gauge(Metrics.Name.ColumnBeforeCount, columnBeforeCount)
    metrics.gauge(Metrics.Name.ColumnAfterCount, columnAfterCount)
    val elapsedMins = (System.currentTimeMillis() - start) / 60000
    metrics.gauge(Metrics.Name.LatencyMinutes, elapsedMins)
  }
}

object LogFlattenerJob {

  // How many days back fetchSchemas looks for a schema_hash referenced by the logs. Covers a fetcher
  // restart that published a new hash on a prior ds; kept small since the fetcher republishes each
  // served join's schema roughly every couple of hours.
  val SchemaLookbackDays: Int = 3

  def readSchemaTableProperties(tableUtils: TableUtils, logTable: String): Map[String, String] = {
    val curTblProps = tableUtils.getTableProperties(logTable).getOrElse(Map.empty)
    curTblProps
      .filterKeys(_.startsWith(Constants.SchemaHash))
      .map { case (key, value) =>
        (key.substring(Constants.SchemaHash.length + 1), value)
      }
      .toMap
  }
}
