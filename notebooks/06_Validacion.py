# Databricks notebook source
# MAGIC %run ./00_Config

# COMMAND ----------

# =====================================================================
# PASO V2 - VALIDACIÓN FINAL DEL PIPELINE (tarea final del Job)
# Problema: el Job debe fallar si el resultado no es confiable, en vez de terminar "en verde" con datos malos.
# Acción: 6 chequeos automáticos; se guardan en control.validaciones y, si alguno falla, se lanza
#         una excepción (la tarea queda FAILED y el Job aplica reintentos/notificaciones).
#         Parámetro forzar_error=true simula una falla para evidenciar reintentos.
# Resultado esperado: 6 chequeos OK con forzar_error=false.
# =====================================================================
dbutils.widgets.text("forzar_error", "false")
dbutils.widgets.text("job_run_id", "manual")
FORZAR_ERROR = dbutils.widgets.get("forzar_error").strip().lower() == "true"
JOB_RUN_ID   = dbutils.widgets.get("job_run_id")

w_ult = Window.partitionBy("fuente", "batch_id").orderBy(F.desc("inicio_ts"))
ult = (spark.table(f"{ESQ_CONTROL}.registro_lotes").filter("capa = 'SILVER'")
       .withColumn("_n", F.row_number().over(w_ult)).filter("_n = 1"))
chequeos = []

# 1. N_origen = aceptados + rechazados + duplicados en cada fuente/lote
malos = ult.filter("estado <> 'OK' OR n_origen <> n_aceptados + n_rechazados + n_duplicados").count()
chequeos.append(("Conciliación por fuente y lote", ult.count(), malos))

# 2. Totales iguales a la línea base de la Fase A (11101 = 10643 + 450 + 8)
tot = ult.agg(*[F.sum(c).alias(c) for c in ["n_origen", "n_aceptados", "n_rechazados", "n_duplicados"]]).first()
esp = (spark.table(f"{ESQ_CONTROL}.conciliacion_esperada")
       .agg(*[F.sum(c).alias(c) for c in ["n_origen", "n_aceptados", "n_rechazados", "n_duplicados"]]).first())
chequeos.append(("Totales vs. línea base Fase A", 4, sum(int(tot[c] != esp[c]) for c in esp.asDict())))

# 3. Silver = Gold dentro de la tolerancia (última corrida de G6)
cg = spark.table(f"{ESQ_CONTROL}.conciliacion_silver_gold")
cg = cg.filter(F.col("run_id") == cg.agg(F.max("run_id")).first()[0])
chequeos.append(("Conciliación monetaria Silver vs Gold (±0.01)", cg.count(), cg.filter("estado <> 'OK'").count()))

# 4. Bronze nunca fue sobrescrito ni borrado (historial Delta)
prohibidas = ["DELETE", "UPDATE", "MERGE", "TRUNCATE", "REPLACE TABLE AS SELECT", "CREATE OR REPLACE TABLE AS SELECT"]
n_ops, n_malas = 0, 0
for t in sorted(set(TABLAS_BRONZE.values())):
    if spark.catalog.tableExists(f"{ESQ_BRONZE}.{t}"):
        h = spark.sql(f"DESCRIBE HISTORY {ESQ_BRONZE}.{t}")
        n_ops += h.count()
        n_malas += h.filter(F.col("operation").isin(prohibidas)
                            | (F.col("operationParameters.mode") == "Overwrite")).count()
chequeos.append(("Bronze solo append (sin overwrite/delete)", n_ops, n_malas))

# 5. Un solo registro por pedido en Silver y en Gold
so, fv = spark.table(f"{ESQ_SILVER}.ordenes"), spark.table(f"{ESQ_GOLD}.fact_ventas")
chequeos.append(("order_id único en silver.ordenes y fact_ventas", so.count() + fv.count(),
                 (so.count() - so.select("order_id").distinct().count()) + (so.count() - fv.count())))

# 6. Falla simulada (solo para evidenciar reintentos)
chequeos.append(("Falla simulada (forzar_error)", 1, int(FORZAR_ERROR)))

df_val = (spark.createDataFrame(chequeos, "chequeo string, evaluados long, fallas long")
          .withColumn("estado", F.when(F.col("fallas") == 0, "OK").otherwise("FALLA"))
          .withColumn("job_run_id", F.lit(JOB_RUN_ID)).withColumn("validado_ts", F.current_timestamp()))
df_val.write.format("delta").mode("append").saveAsTable(f"{ESQ_CONTROL}.validaciones")
display(df_val)

fallidos = [r["chequeo"] for r in df_val.filter("estado = 'FALLA'").collect()]
if fallidos:
    raise Exception(f"Validación fallida: {fallidos}")
print("PIPELINE VALIDADO: todos los chequeos OK")