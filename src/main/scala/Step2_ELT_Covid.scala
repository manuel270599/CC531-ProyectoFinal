import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object Step2_ELT_Covid {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("CC531_Step2_ELT_Covid19")
      .enableHiveSupport()
      .getOrCreate()

    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")

    println("=== 1. LECTURA CSV CRUDO DESDE HDFS Y CONVERSION A PARQUET ===")
    val dfRaw = spark.read
      .option("header", "true")
      .option("delimiter", ";")
      .option("inferSchema", "false")
      .csv("hdfs:///user/hadoop/covid_raw/fallecidos_covid.csv")

    val rawCount = dfRaw.count()
    println(s"Registros crudos leidos: $rawCount")
    dfRaw.write.mode("overwrite").parquet("hdfs:///user/hadoop/covid_warehouse/raw_parquet")

    println("=== 2. CREACION DE BASE DE DATOS LOGICA EN HIVE METASTORE ===")
    spark.sql("CREATE DATABASE IF NOT EXISTS covid_pnda_2026")
    spark.sql("USE covid_pnda_2026")
    spark.sql("""
      CREATE TABLE IF NOT EXISTS stg_fallecidos_covid
      USING PARQUET
      LOCATION 'hdfs:///user/hadoop/covid_warehouse/raw_parquet'
    """)

    println("=== 3. LIMPIEZA, ESTANDARIZACION E INGENIERIA DE VARIABLES ===")
    val dfClean = spark.table("stg_fallecidos_covid")
      .filter($"EDAD_DECLARADA".isNotNull && $"FECHA_FALLECIMIENTO".isNotNull && $"DEPARTAMENTO".isNotNull)
      .withColumn("edad", $"EDAD_DECLARADA".cast(IntegerType))
      .filter($"edad" >= 0 && $"edad" <= 115)
      .withColumn("sexo_clean", upper(trim($"SEXO")))
      .filter($"sexo_clean".isin("MASCULINO", "FEMENINO"))
      .withColumn("departamento_clean", upper(trim($"DEPARTAMENTO")))
      .withColumn("provincia_clean", upper(trim($"PROVINCIA")))
      .withColumn("distrito_clean", upper(trim($"DISTRITO")))
      .withColumn("criterio_def", trim($"CLASIFICACION_DEF"))
      .withColumn("ubigeo_num", coalesce($"UBIGEO".cast(IntegerType), lit(0)))
      .withColumn("cod_departamento", floor($"ubigeo_num" / 10000))
      .withColumn("anio_fall", substring($"FECHA_FALLECIMIENTO", 1, 4).cast(IntegerType))
      .withColumn("mes_fall", substring($"FECHA_FALLECIMIENTO", 5, 2).cast(IntegerType))
      .withColumn("dia_fall", substring($"FECHA_FALLECIMIENTO", 7, 2).cast(IntegerType))
      .filter($"anio_fall".between(2020, 2026) && $"mes_fall".between(1, 12))
      .withColumn("ola_pandemica",
        when($"anio_fall" === 2020, 1)
        .when($"anio_fall" === 2021 && $"mes_fall" <= 7, 2)
        .when($"anio_fall" === 2021 && $"mes_fall" > 7, 3)
        .when($"anio_fall" === 2022, 4)
        .otherwise(5)
      )
      .withColumn("grupo_etario",
        when($"edad" < 18, "01_MENOR_18")
        .when($"edad" < 30, "02_JOVEN_18_29")
        .when($"edad" < 60, "03_ADULTO_30_59")
        .when($"edad" < 80, "04_ADULTO_MAYOR_60_79")
        .otherwise("05_LONGEVO_80_MAS")
      )
      .withColumn("label_adulto_mayor", when($"edad" >= 60, 1.0).otherwise(0.0))
      .withColumn("label_criterio_virologico", when(lower($"criterio_def").contains("virol"), 1.0).otherwise(0.0))
      .select(
        $"UUID".as("uuid"),
        $"anio_fall", $"mes_fall", $"dia_fall", $"ola_pandemica",
        $"edad", $"grupo_etario", $"sexo_clean".as("sexo"),
        $"criterio_def", $"departamento_clean".as("departamento"),
        $"provincia_clean".as("provincia"), $"distrito_clean".as("distrito"),
        $"ubigeo_num", $"cod_departamento",
        $"label_adulto_mayor", $"label_criterio_virologico"
      )

    dfClean.write.mode("overwrite").saveAsTable("fact_fallecidos_covid")
    val cleanCount = spark.table("fact_fallecidos_covid").count()
    println(s"=== REGISTROS LIMPIOS GUARDADOS EN fact_fallecidos_covid: $cleanCount ===")

    val q1 = spark.sql("""
      SELECT departamento, sexo, COUNT(*) AS total_fallecidos,
             ROUND(AVG(edad), 2) AS edad_promedio,
             SUM(CAST(label_adulto_mayor AS INT)) AS total_adultos_mayores
      FROM fact_fallecidos_covid GROUP BY departamento, sexo ORDER BY total_fallecidos DESC
    """)
    q1.show(10, false)
    q1.coalesce(1).write.mode("overwrite").json("hdfs:///user/hadoop/covid_outputs/q1_departamento_sexo")

    val q2 = spark.sql("""
      SELECT anio_fall, mes_fall, ola_pandemica, COUNT(*) AS fallecidos_mes,
             ROUND(AVG(edad), 2) AS edad_media
      FROM fact_fallecidos_covid GROUP BY anio_fall, mes_fall, ola_pandemica ORDER BY anio_fall ASC, mes_fall ASC
    """)
    q2.show(12, false)
    q2.coalesce(1).write.mode("overwrite").json("hdfs:///user/hadoop/covid_outputs/q2_evolucion_temporal")

    val q3 = spark.sql("""
      SELECT criterio_def, grupo_etario, COUNT(*) AS total_casos,
             ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER(), 2) AS porcentaje_nacional
      FROM fact_fallecidos_covid GROUP BY criterio_def, grupo_etario ORDER BY total_casos DESC
    """)
    q3.show(12, false)
    q3.coalesce(1).write.mode("overwrite").json("hdfs:///user/hadoop/covid_outputs/q3_criterio_grupo_etario")

    spark.stop()
  }
}
