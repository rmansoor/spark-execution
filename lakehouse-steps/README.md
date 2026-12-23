# Lakehouse steps (CWDI-299, CWDI-300) and Parquet on Spark (CWDI-301)

Two PDI steps that run only on the Spark engine, in the Spoon category "Lakehouse":

| Step | What it does |
|---|---|
| Delta Table Input | Reads a Delta table by name (`catalog.schema.table`) or by path. Optional version or timestamp (time travel) and a Spark SQL filter. The field list fixes the output row; each field can read a column with another name. Spark reads only the listed columns and pushes the filter down to the Delta scan. |
| Delta Table Output | Writes the incoming rows by name or by path. Modes: `append`, `overwrite`, `replace_where` (overwrite only the rows that match a condition). Optional schema evolution ("Add new columns to the table", Delta `mergeSchema`) and partition columns. The rows also go on to the next step unchanged. |

When the target table exists, Delta Table Output casts each field to the type of the table column with the same
name. PDI has fewer types than Delta (an Integer is always a long, a Date is a timestamp), so without the cast an
Integer field could not be written to an `INT` column. Spark 4 casts in ANSI mode: a value that does not fit fails
the write instead of changing.

On the Kettle engine both steps stop the transformation at start-up with the message
"<step> runs only on the Spark engine". The capability registry lists them as native and Spark-only
(`spark-only-steps.txt`), for the readiness analyzer and the parity checker.

## Parquet on both engines: the DuckDB Parquet steps (CWDI-301)

Parquet has no Spark-only step. The engine runs the existing **DuckDB Parquet Input** and **DuckDB Parquet Output**
steps of parquet-plugin (step IDs `DuckDBParquetInput`, `DuckDBParquetOutput`), so one transformation runs on both
engines: the Kettle engine reads and writes with DuckDB, the Spark engine with Spark
(`DuckDBParquetInputSparkOperation`, `DuckDBParquetOutputSparkOperation`). `DuckDBParquetSparkOperationTest` runs the
DuckDB steps on the Kettle engine and the operations on Spark over the same files and compares the rows.

| Setting | On Spark |
|---|---|
| Files, folders (every `*.parquet` below), wildcards | the same; a folder without Parquet files counts as nothing found |
| Combine files by column name | `mergeSchema` and `unionByName` |
| Hive partition folders as columns | Spark's partition discovery |
| Include the source file name | the file path, as DuckDB reports it for local files |
| Row limit, do not fail when no files are found | the same |
| Table format DELTA | Delta source, latest version |
| Table format ICEBERG | runs as a generic step (DuckDB on the driver) |
| Output file name (date, time, custom stamp, extension), overwrite, create parent folder | the same checks; Spark writes **a folder** with that name holding part files, which DuckDB Parquet Input reads as one data set |
| Output field list, Parquet types, precision and scale; compression | the same types and codecs |
| Rows per row group, add to result, DuckDB memory limit | no Spark equivalent; ignored |

Timestamps are written UTC-adjusted in microseconds, as the DuckDB step writes them. Spark's own default (INT96) has
no UTC flag, and the DuckDB step reads unflagged timestamps as wall-clock time in the JVM time zone. Parquet files
with INT96 timestamps from other Spark or Hive jobs therefore read differently on the two engines: Spark treats them
as instants, DuckDB as local wall-clock time.

parquet-plugin must be in `data-integration/plugins/` where the driver loads PDI, and it needs the PDI 11 fix of
`getFields` (branch `fix/pdi11-getfields`): without it the input step declares no output fields on PDI 11.

## Layout

- `lakehouse-steps` (this module, artifact `pdi-lakehouse-steps`): step settings, dialogs, messages, icons. No Spark
  dependency. The build makes `pdi-lakehouse-steps-<version>.zip`; unzip it into `data-integration/plugins/`. The
  addon assembly includes it.
- `pdi-spark-app/pdi-spark-engine-operations`: `DeltaTableInputSparkOperation` and `DeltaTableOutputSparkOperation`.
  They read the step settings from the step XML (`StepSettings`), because the step classes are in another plugin
  class loader on the driver.

## Running

The plugin has to be in `data-integration/plugins/` on the PDI client and wherever the Spark driver loads PDI from
(for Kubernetes, the image built by `assemblies/k8s-image`).

Delta itself (`delta-spark_2.13` and `delta-storage`, version 4.0.1 for Spark 4.0) is `provided`:

- **Databricks:** built into the runtime, nothing to add.
- **Kubernetes or YARN:** add both jars to Spark's jars (for the image: `EXTRA_JARS=<folder> build-image.sh ...`).
  Reading and writing by path needs only the jars. Table names need Delta's catalog, set in the daemon's
  `application.properties`:

  ```
  spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension
  spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog
  ```

## Tests

- `DeltaTableMetaTest` (this module): XML round trip, output row, checks, and the Kettle-engine refusal.
- `DuckDBParquetSparkOperationTest` (operations module): the DuckDB Parquet steps on both engines (see above). It
  needs parquet-plugin in the local Maven repository: `mvn install -Dduckdb.extensions.skip=true` in parquet-plugin.
- `DeltaTableSparkOperationTest` (operations module), on a local Spark session with Delta tables in a temporary
  folder: append and read by path, read an older version, overwrite, replace_where (including a row outside the
  condition, which fails and leaves the table unchanged), new columns with and without mergeSchema, table names with a
  filter and time travel, casting to an existing `INT` column (including an overflow, which fails), partition columns,
  and row counts.

## Not done yet

- Licence checks (`plugin.delta`, `plugin.spark-engine`): licensing comes last in the plan.
- "Get fields" in the input dialog: it needs the table schema from Spark. The design routes catalog browsing through
  the daemon (section 8.3); until then the fields are typed in.
- A run on the kind cluster: it needs a new image with the Delta jars and this plugin.
- Delta Table Merge and Delta Maintenance (design section 8.1) have their own stories.
