# Databricks notebook source
# MAGIC %run ./00_Config

# COMMAND ----------

# =====================================================================
# PASO B2 - INGESTA BRONZE DEL LOTE 01
# Problema: Silver no debe leer archivos sueltos; se necesita una copia fiel, consultable y trazable.
# Acción: cargar las 7 fuentes del LOTE_01 tal como llegaron (sin limpiar, sin quitar duplicados),
#         agregando source_file, batch_id, ingest_ts, run_id, source_sha256 y record_hash. Modo APPEND.
# Resultado esperado: 7 filas con estado OK y 10948 filas en total
#   (5006 + 300 + 220 + 502 + 4600 + 80 + 240). El lote 02 se carga en la Fase D.
# =====================================================================
RUN_BRONZE = nuevo_run_id("BRONZE")
resultado = [ingerir_bronze(fuente, RUN_BRONZE) for fuente, f in FUENTES.items() if f["lote"] == LOTE_01]
df_res = spark.createDataFrame(resultado, "fuente string, tabla string, filas_cargadas long, estado string")
display(df_res)
print("run_id:", RUN_BRONZE, "| total cargado:", sum(r[2] for r in resultado), "(esperado 10948)")

# COMMAND ----------

# =====================================================================
# PASO B3 - CONTEOS POR ARCHIVO / LOTE (evidencia de la Fase B)
# Problema: hay que demostrar que no se perdió ni se agregó ninguna fila al pasar del archivo a Bronze.
# Acción: comparar filas por (tabla, source_file, batch_id) contra lo esperado del perfilado.
# Resultado esperado: 7 filas con coincide = true.
# =====================================================================
filas_cnt = []
for fuente, f in FUENTES.items():
    tabla = f"{ESQ_BRONZE}.{TABLAS_BRONZE[fuente]}"
    if f["lote"] != LOTE_01 or not spark.catalog.tableExists(tabla):
        continue
    for r in (spark.table(tabla).filter(F.col("batch_id") == LOTE_01)
                   .groupBy("source_file", "batch_id").count().collect()):
        filas_cnt.append((tabla, r["source_file"], r["batch_id"], f["filas_esperadas"], r["count"],
                          r["count"] == f["filas_esperadas"]))
display(spark.createDataFrame(filas_cnt,
        "tabla string, source_file string, batch_id string, esperado long, en_bronze long, coincide boolean"))

# COMMAND ----------

# =====================================================================
# PASO B4 - BRONZE CONSERVA EL DATO ORIGINAL
# Problema: Bronze no debe corregir nada; los errores se tratan en Silver con reason_code.
# Acción: comprobar que siguen los duplicados, las fechas dd/MM, los precios con coma y el JSON anidado.
# Resultado esperado: ordenes 5006 filas / 5000 record_hash distintos (6 duplicados exactos);
#   450 fechas con '/', 94 precios con coma, 44 'sin_precio'; clientes con columna 'contact' tipo struct.
# =====================================================================
b_ord = spark.table(f"{ESQ_BRONZE}.ordenes")
display(b_ord.agg(
    F.count("*").alias("filas"),
    F.countDistinct("record_hash").alias("record_hash_distintos"),
    F.sum(F.col("order_date").contains("/").cast("int")).alias("fechas_con_barra"),
    F.sum(F.col("unit_price").contains(",").cast("int")).alias("precios_con_coma"),
    F.sum((F.col("unit_price") == "sin_precio").cast("int")).alias("sin_precio")))
print("Tipos en bronze.ordenes (todo texto salvo columnas técnicas):")
print([(c, t) for c, t in b_ord.dtypes])
print("Tipos en bronze.clientes:")
print(spark.table(f"{ESQ_BRONZE}.clientes").dtypes)

# COMMAND ----------

# =====================================================================
# PASO B5 - PRUEBA DE IDEMPOTENCIA DE BRONZE
# Problema: si el Job se re-ejecuta, Bronze no debe duplicar el histórico.
# Acción: volver a ejecutar la ingesta del LOTE_01 con otro run_id.
# Resultado esperado: 7 fuentes con estado OMITIDO_YA_INGERIDO y los conteos de B3 sin cambios.
# =====================================================================
RUN_REPETIDO = nuevo_run_id("BRONZE")
repetido = [ingerir_bronze(fuente, RUN_REPETIDO) for fuente, f in FUENTES.items() if f["lote"] == LOTE_01]
display(spark.createDataFrame(repetido, "fuente string, tabla string, filas_cargadas long, estado string"))
display(spark.createDataFrame(
    [(t, spark.table(f"{ESQ_BRONZE}.{t}").count()) for t in sorted(set(TABLAS_BRONZE.values()))
     if spark.catalog.tableExists(f"{ESQ_BRONZE}.{t}")], "tabla string, filas long"))

# COMMAND ----------

# =====================================================================
# PASO B6 - BITÁCORA E HISTORIAL DELTA
# Acción: mostrar control.registro_lotes y el historial Delta de bronze.ordenes.
# Resultado esperado: 7 OK + 7 OMITIDO_YA_INGERIDO; en el historial solo operaciones de escritura
#   en modo Append (ninguna Overwrite, ningún DROP).
# =====================================================================
display(spark.table(f"{ESQ_CONTROL}.registro_lotes").filter("capa = 'BRONZE'")
             .select("run_id", "batch_id", "fuente", "n_origen", "n_aceptados", "estado", "mensaje")
             .orderBy("inicio_ts", "fuente"))
display(spark.sql(f"DESCRIBE HISTORY {ESQ_BRONZE}.ordenes")
             .select("version", "timestamp", "operation", F.col("operationParameters.mode").alias("modo")))