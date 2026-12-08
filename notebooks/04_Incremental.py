# Databricks notebook source
# MAGIC %run ./00_Config

# COMMAND ----------

# =====================================================================
# PASO D2 - ESTADO ANTES DEL INCREMENTAL
# Problema: para probar el incremental hay que poder comparar Silver antes y después.
# Acción: tomar una "foto" de silver.ordenes (filas, importe, estados y una huella del contenido)
#         y guardarla en control.evidencia_incremental (append).
# Resultado esperado: 4716 pedidos; 0 con promotion_code; 0 con warn_status_reversal.
# =====================================================================
COLS_NEGOCIO = ["order_id", "customer_id", "product_id", "order_date", "quantity", "unit_price", "amount",
                "currency", "status", "channel", "source_system", "promotion_code", "fecha_vigencia"]

def foto_silver(etapa, run_id):
    t = spark.table(f"{ESQ_SILVER}.ordenes")
    return (t.agg(
            F.count("*").alias("pedidos"),
            F.sum("amount").cast("decimal(18,2)").alias("importe_total"),
            F.sum((F.col("status") == "DELIVERED").cast("int")).alias("delivered"),
            F.sum((F.col("status") == "PENDING").cast("int")).alias("pending"),
            F.sum((F.col("status") == "CANCELLED").cast("int")).alias("cancelled"),
            F.sum(F.col("promotion_code").isNotNull().cast("int")).alias("con_promotion_code"),
            F.sum(F.col("warn_status_reversal").cast("int")).alias("warn_status_reversal"),
            F.sha2(F.concat_ws("|", F.sort_array(F.collect_list(
                F.sha2(F.concat_ws("|", *[F.col(c).cast("string") for c in COLS_NEGOCIO]), 256)))), 256)
             .alias("huella_contenido"))
            .select(F.lit(etapa).alias("etapa"), F.lit(run_id).alias("run_id"), "*",
                    F.current_timestamp().alias("tomada_ts")))

def guardar_foto(etapa, run_id):
    f = foto_silver(etapa, run_id)
    f.write.format("delta").mode("append").saveAsTable(f"{ESQ_CONTROL}.evidencia_incremental")
    return f

RUN_INC = nuevo_run_id("INCREMENTAL")
display(guardar_foto("1_ANTES_LOTE_02", RUN_INC))
# Versión Delta actual: en D5 se lee esta misma versión con time travel para comparar fila a fila
VERSION_ANTES = DeltaTable.forName(spark, f"{ESQ_SILVER}.ordenes").history(1).select("version").first()[0]
print("Versión Delta de silver.ordenes antes del lote 02:", VERSION_ANTES)

# COMMAND ----------

# =====================================================================
# PASO D3 - BRONZE DEL LOTE 02 (append, el lote 01 no se toca)
# Problema: llega un archivo JSON con columnas nuevas (last_updated_at, promotion_code), un campo
#           fuera de contrato (unknown_field) y un registro incompleto.
# Acción: ingerir_bronze conserva TODO tal cual (incluido unknown_field) en bronze.ordenes_cambios.
# Resultado esperado: OK 153 filas; bronze.ordenes sigue con 5006 (histórico intacto).
# =====================================================================
display(spark.createDataFrame([ingerir_bronze("ordenes_lote_02", RUN_INC)],
        "fuente string, tabla string, filas_cargadas long, estado string"))
print("bronze.ordenes:", spark.table(f"{ESQ_BRONZE}.ordenes").count(),
      "| bronze.ordenes_cambios:", spark.table(f"{ESQ_BRONZE}.ordenes_cambios").count())
print("Columnas del lote 02:", spark.table(f"{ESQ_BRONZE}.ordenes_cambios").columns)

# COMMAND ----------

# =====================================================================
# PASO D4 - SILVER DEL LOTE 02 (mismas reglas que el lote 01 + MERGE con precedencia)
# Problema: 51 pedidos cambian de estado, 100 son nuevos y 2 traen problemas de esquema.
# Acción: procesar_ordenes(LOTE_02): reglas R04-R14 -> cuarentena; aceptados -> MERGE por order_id
#         (gana la mayor fecha_vigencia: last_updated_at 2026-12-02 > 2026-12-01 del lote 01).
# Resultado esperado: 153 = 146 aceptados + 7 rechazados + 0 duplicados
#   (SCHEMA_MISSING_FIELDS 2 -O005102 trae además SCHEMA_UNKNOWN_FIELD en reason_codes-,
#    INVALID_DATE 1, INVALID_PRICE 1, ORPHAN_CUSTOMER 2, INVALID_QTY 1); MERGE 98 insertados, 48 actualizados.
# =====================================================================
r = procesar_ordenes(LOTE_02, RUN_INC)
print(f"Órdenes {r[1]}: origen {r[2]} = aceptados {r[3]} + rechazados {r[4]} + duplicados {r[5]} -> cuadra {r[6]}")
print(f"MERGE: insertados {r[7]}, actualizados {r[8]}")
display(spark.table(f"{ESQ_SILVER}.cuarentena").filter("fuente = 'ordenes_lote_02'")
             .select("clave_negocio", "reason_code", "reason_codes", "registro_original").orderBy("reason_code"))

# COMMAND ----------

# =====================================================================
# PASO D5 - ESTADO DESPUÉS Y CAMBIOS FILA A FILA
# Problema: hay que demostrar qué cambió exactamente y que nada más se alteró.
# Acción: nueva foto + comparación por order_id contra la versión Delta anterior (time travel).
# Resultado esperado: 4814 pedidos (4716 + 98), importe 2402366.79; NUEVO 98, MODIFICADO 21,
#   ACTUALIZADO_SIN_CAMBIO_DE_VALOR 27, SIN_CAMBIO 4668; transiciones PENDING->DELIVERED 14 y
#   CANCELLED->DELIVERED 7 (= warn_status_reversal); 48 con promotion_code.
# =====================================================================
display(guardar_foto("2_DESPUES_LOTE_02", RUN_INC))
antes = spark.sql(f"""SELECT order_id, status AS status_antes, amount AS amount_antes
                      FROM {ESQ_SILVER}.ordenes VERSION AS OF {VERSION_ANTES}""")
despues = spark.table(f"{ESQ_SILVER}.ordenes").select("order_id", "status", "amount", "batch_id")
cambios = (despues.join(antes, "order_id", "left")
           .withColumn("tipo_cambio",
               F.when(F.col("status_antes").isNull(), "NUEVO")
                .when((F.col("status") != F.col("status_antes")) | (F.col("amount") != F.col("amount_antes")), "MODIFICADO")
                .when(F.col("batch_id") == LOTE_02, "ACTUALIZADO_SIN_CAMBIO_DE_VALOR")
                .otherwise("SIN_CAMBIO")))
display(cambios.groupBy("tipo_cambio").count().orderBy("tipo_cambio"))
display(cambios.filter("tipo_cambio = 'MODIFICADO'")
               .groupBy(F.concat_ws(" -> ", "status_antes", "status").alias("transicion")).count())

# COMMAND ----------

# =====================================================================
# PASO D6 - REPETIR EL LOTE 02 (prueba de idempotencia exigida por el enunciado)
# Problema: re-ejecutar el incremental no debe modificar cantidades ni importes.
# Acción: volver a correr Bronze + Silver del lote 02 con otro run_id.
# Resultado esperado: Bronze OMITIDO_YA_INGERIDO; Silver 153 = 146 + 7 + 0 con MERGE 0 / 0;
#   foto 3 idéntica a la foto 2 (mismos pedidos, importe y huella_contenido).
# =====================================================================
RUN_REP = nuevo_run_id("INCREMENTAL")
print(ingerir_bronze("ordenes_lote_02", RUN_REP))
r2 = procesar_ordenes(LOTE_02, RUN_REP)
print(f"Repetición: origen {r2[2]} = {r2[3]} + {r2[4]} + {r2[5]} | MERGE insertados {r2[7]}, actualizados {r2[8]}")
guardar_foto("3_DESPUES_REPETIR_LOTE_02", RUN_REP)
ev = (spark.table(f"{ESQ_CONTROL}.evidencia_incremental")
      .filter(F.col("run_id").isin(RUN_INC, RUN_REP)).orderBy("etapa"))
display(ev.drop("tomada_ts"))
fotos = {r["etapa"]: (r["pedidos"], r["importe_total"], r["huella_contenido"]) for r in ev.collect()}
f2, f3 = fotos["2_DESPUES_LOTE_02"], fotos["3_DESPUES_REPETIR_LOTE_02"]
print("IDEMPOTENTE:", f2 == f3)

# COMMAND ----------

# =====================================================================
# PASO D7 - ESQUEMA VARIABLE Y CONCILIACIÓN DEL LOTE 02
# Problema: el enunciado pide manejo documentado del esquema variable.
# Acción: mostrar que Bronze guarda las columnas nuevas, que Silver mantiene su esquema fijo
#         (promotion_code nullable; unknown_field no entra) y la bitácora del lote 02.
# Resultado esperado: unknown_field solo en Bronze; bitácora: Bronze OK 153 + OMITIDO;
#   Silver 2 corridas de 153 = 146 + 7 + 0 (la 2da con 0 insertados / 0 actualizados).
# =====================================================================
print("Bronze ordenes_cambios:", spark.table(f"{ESQ_BRONZE}.ordenes_cambios").columns)
print("Silver ordenes        :", spark.table(f"{ESQ_SILVER}.ordenes").columns)
display(spark.table(f"{ESQ_CONTROL}.registro_lotes").filter(F.col("batch_id") == LOTE_02)
             .select("run_id", "capa", "fuente", "n_origen", "n_aceptados", "n_rechazados", "n_duplicados",
                     "n_insertados", "n_actualizados", "estado", "mensaje").orderBy("inicio_ts"))