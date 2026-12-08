# Databricks notebook source
# MAGIC %run ./00_Config

# COMMAND ----------

# =====================================================================
# PASO S2 - ESTRUCTURA DE SILVER (solo si no existe)
# Problema: el MERGE de órdenes necesita una tabla destino con esquema fijo, incluida la columna
#           nueva promotion_code del lote 02 (evolución controlada, nullable).
# Acción: crear silver.ordenes con CREATE TABLE IF NOT EXISTS (re-ejecutar no borra nada).
# Resultado esperado: tabla vacía la primera vez; las demás tablas Silver se crean al escribir.
# =====================================================================
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {ESQ_SILVER}.ordenes (
    order_id STRING NOT NULL, customer_id STRING, product_id STRING, order_date DATE,
    quantity INT, unit_price DECIMAL(18,2), amount DECIMAL(18,2) COMMENT 'quantity * unit_price',
    currency STRING, status STRING, status_anterior STRING COMMENT 'Estado antes de la última actualización',
    warn_status_reversal BOOLEAN COMMENT 'R17: CANCELLED -> DELIVERED',
    channel STRING, source_system STRING, promotion_code STRING COMMENT 'R15: columna nueva del lote 02',
    fecha_vigencia TIMESTAMP COMMENT 'Precedencia del MERGE (last_updated_at o 2026-12-01 para el lote 01)',
    batch_id STRING, source_file STRING, record_hash STRING, run_id STRING, silver_ts TIMESTAMP
) USING DELTA
COMMENT 'Pedidos válidos, 1 fila por order_id, versión vigente'
""")
print("silver.ordenes lista. Filas actuales:", spark.table(f"{ESQ_SILVER}.ordenes").count())

# COMMAND ----------

# =====================================================================
# PASO S3 - PRODUCTOS Y CLIENTES (dimensiones que necesitan las órdenes para validar orfandad)
# Problema: productos llega tipado (Parquet); clientes llega anidado, con 2 duplicados exactos,
#           18 emails nulos y ciudades con espacios/mayúsculas.
# Acción: productos -> DECIMAL; clientes -> aplanar, trim/initcap ciudad, lower email, bandera email nulo,
#         duplicados exactos a silver.descartes_duplicados (DUP_EXACT).
# Resultado esperado: productos 80 = 80 + 0 + 0 ; clientes 502 = 500 + 0 + 2 ; 7 ciudades distintas.
# =====================================================================
RUN_SILVER = nuevo_run_id("SILVER")
conciliacion = []

# ---- productos
inicio = datetime.datetime.now()
b = leer_bronze("productos", LOTE_01); orig = columnas_originales(b)
unicos, dups = separar_duplicados(b)
p = aplicar_reglas(unicos, [
    ("SCHEMA_MISSING_FIELDS", F.col("product_id").isNull()),
    ("INVALID_PRICE", F.expr("try_cast(unit_price_usd AS DECIMAL(18,2))").isNull()
                      | (F.expr("try_cast(unit_price_usd AS DECIMAL(18,2))") <= 0)),
])
prod_ok = p.filter("reason_code IS NULL").select(
    "product_id", F.trim("product_name").alias("product_name"), F.initcap(F.trim("category")).alias("category"),
    F.expr("try_cast(unit_price_usd AS DECIMAL(18,2))").alias("unit_price_usd"),
    F.expr("try_cast(cost_usd AS DECIMAL(18,2))").alias("cost_usd"),
    F.expr("try_cast(active AS BOOLEAN)").alias("active"),
    "batch_id", "source_file", "record_hash", F.lit(RUN_SILVER).alias("run_id"))
escribir_por_lote(prod_ok, f"{ESQ_SILVER}.productos", LOTE_01)
conciliacion.append(cerrar_fuente("productos", LOTE_01, RUN_SILVER, b.count(), prod_ok.count(),
                                  p.filter("reason_code IS NOT NULL"), dups, "product_id", orig, inicio))

# ---- clientes
inicio = datetime.datetime.now()
b = leer_bronze("clientes", LOTE_01); orig = columnas_originales(b)
unicos, dups = separar_duplicados(b)
c = aplanar(unicos.select(*orig, *COLUMNAS_TECNICAS)).withColumn("_versiones",
        F.count("*").over(Window.partitionBy("customer_id")))
c = aplicar_reglas(c, [
    ("SCHEMA_MISSING_FIELDS", F.col("customer_id").isNull()),
    ("DUP_CONFLICT",          F.col("_versiones") > 1),
])
cli_ok = c.filter("reason_code IS NULL").select(
    "customer_id", F.trim("name").alias("name"),
    F.lower(F.trim("contact_email")).alias("email"), F.trim("contact_phone").alias("phone"),
    F.initcap(F.trim("address_city")).alias("city"), F.upper(F.trim("address_country")).alias("country"),
    F.upper(F.trim("segment")).alias("segment"), fecha_multiformato("signup_at").alias("signup_date"),
    F.col("contact_email").isNull().alias("warn_email_null"),
    "batch_id", "source_file", "record_hash", F.lit(RUN_SILVER).alias("run_id"))
escribir_por_lote(cli_ok, f"{ESQ_SILVER}.clientes", LOTE_01)
# Para la cuarentena se conserva el registro ORIGINAL (anidado), no el aplanado
c_rech = (c.filter("reason_code IS NOT NULL").select("record_hash", "reason_code", "reason_codes")
            .join(unicos, "record_hash"))
conciliacion.append(cerrar_fuente("clientes", LOTE_01, RUN_SILVER, b.count(), cli_ok.count(),
                                  c_rech, dups, "customer_id", orig, inicio))

display(spark.createDataFrame(conciliacion, "fuente string, batch_id string, n_origen long, n_aceptados long, "
                              "n_rechazados long, n_duplicados long, cuadra boolean"))
display(spark.table(f"{ESQ_SILVER}.clientes").groupBy("city").count().orderBy("city"))

# COMMAND ----------

# =====================================================================
# PASO S4 - ÓRDENES DEL LOTE 01 (normalización + cuarentena + MERGE)
# Problema: fechas en 2 formatos, precios con coma y 'sin_precio', cantidades 0/-2, estados con
#           espacios/mayúsculas, clientes/productos inexistentes y 6 filas duplicadas.
# Acción: R01 duplicados -> descartes; R03/R06/R10 se corrigen; R04/R05/R07/R08/R09/R11/R12 -> cuarentena
#         con UN reason_code principal (prioridad de la Fase A) y la lista completa en reason_codes;
#         los aceptados entran a silver.ordenes con MERGE por order_id.
# Resultado esperado: 5006 = 4716 aceptados + 284 rechazados + 6 duplicados ; MERGE: 4716 insertados, 0 actualizados.
# =====================================================================
r = procesar_ordenes(LOTE_01, RUN_SILVER)
conciliacion.append(r[:7])
print(f"Órdenes {r[1]}: origen {r[2]} = aceptados {r[3]} + rechazados {r[4]} + duplicados {r[5]} -> cuadra {r[6]}")
print(f"MERGE: insertados {r[7]}, actualizados {r[8]}")
display(spark.table(f"{ESQ_SILVER}.cuarentena").filter("fuente = 'ordenes_lote_01'")
             .groupBy("reason_code").count().orderBy(F.desc("count")))

# COMMAND ----------

# =====================================================================
# PASO S5 - PAGOS
# Problema: JSON anidado, 39 montos nulos, 30 pagos de un pedido inexistente (O999999),
#           pagos aprobados sobre pedidos cancelados y pagos con fecha anterior al pedido.
# Acción: aplanar; NULL_AMOUNT y ORPHAN_ORDER -> cuarentena; WARN_PAID_CANCELLED y
#         WARN_PAY_BEFORE_ORDER -> se aceptan con bandera. La orfandad se valida contra todos los
#         pedidos que existen en el origen (aunque estén en cuarentena).
# Resultado esperado: 4600 = 4531 + 69 + 0 (39 NULL_AMOUNT + 30 ORPHAN_ORDER); banderas 581 y 2082
#   (en la Fase A eran 588 y 2097 sobre las 4600 filas; 7 y 15 de ellas están entre los 69 rechazados).
# =====================================================================
inicio = datetime.datetime.now()
ref = pedidos_referencia()
b = leer_bronze("pagos", LOTE_01); orig = columnas_originales(b)
unicos, dups = separar_duplicados(b)
pg = (aplanar(unicos.select(*orig, *COLUMNAS_TECNICAS))
      .withColumn("monto", decimal_flexible("payment_amount"))
      .withColumn("respuesta", F.upper(F.trim("gateway_response")))
      .withColumn("event_ts", F.expr("try_to_timestamp(event_time)"))
      .withColumn("_versiones", F.count("*").over(Window.partitionBy("payment_id")))
      .join(ref, "order_id", "left"))
pg = aplicar_reglas(pg, [
    ("SCHEMA_MISSING_FIELDS", F.col("payment_id").isNull() | F.col("order_id").isNull()),
    ("DUP_CONFLICT",          F.col("_versiones") > 1),
    ("INVALID_DATE",          F.col("event_ts").isNull()),
    ("NULL_AMOUNT",           F.col("monto").isNull()),
    ("ORPHAN_ORDER",          F.col("estado_pedido").isNull()),
])
pag_ok = pg.filter("reason_code IS NULL").select(
    "payment_id", "order_id", "event_ts", F.to_date("event_ts").alias("event_date"),
    F.lower(F.trim("payment_method")).alias("method"), F.col("monto").alias("amount"),
    F.upper(F.trim("payment_currency")).alias("currency"), F.upper(F.trim("gateway_provider")).alias("provider"),
    F.col("respuesta").alias("gateway_response"),
    ((F.col("respuesta") == "APPROVED") & (F.col("estado_pedido") == "CANCELLED")).alias("warn_paid_cancelled"),
    (F.to_date("event_ts") < F.col("fecha_pedido")).alias("warn_pay_before_order"),
    "batch_id", "source_file", "record_hash", F.lit(RUN_SILVER).alias("run_id"))
escribir_por_lote(pag_ok, f"{ESQ_SILVER}.pagos", LOTE_01)
p_rech = (pg.filter("reason_code IS NOT NULL").select("record_hash", "reason_code", "reason_codes")
            .join(unicos, "record_hash"))
conciliacion.append(cerrar_fuente("pagos", LOTE_01, RUN_SILVER, b.count(), pag_ok.count(),
                                  p_rech, dups, "payment_id", orig, inicio))
print(conciliacion[-1])
display(spark.table(f"{ESQ_SILVER}.pagos").agg(
    F.sum(F.col("warn_paid_cancelled").cast("int")).alias("warn_paid_cancelled"),
    F.sum(F.col("warn_pay_before_order").cast("int")).alias("warn_pay_before_order")))

# COMMAND ----------

# =====================================================================
# PASO S6 - DEVOLUCIONES
# Problema: devoluciones de pedidos inexistentes, de pedidos cancelados, que exceden lo pedido,
#           con fecha anterior al pedido o sobre pedidos PENDING.
# Acción: ORPHAN_ORDER / RETURN_ON_CANCELLED / RETURN_QTY_EXCEEDS (acumulado por return_date, return_id)
#         -> cuarentena; WARN_RETURN_BEFORE_ORDER y WARN_RETURN_ON_PENDING -> aceptadas con bandera.
# Resultado esperado: 220 = 134 + 86 + 0 (3 + 56 + 27); banderas 68 y 45.
# =====================================================================
inicio = datetime.datetime.now()
ref = pedidos_referencia()
b = leer_bronze("devoluciones", LOTE_01); orig = columnas_originales(b)
unicos, dups = separar_duplicados(b)
w_acum = (Window.partitionBy("order_id").orderBy("return_date", "return_id")
                .rowsBetween(Window.unboundedPreceding, Window.currentRow))
dv = (unicos
      .withColumn("cantidad_devuelta", entero_seguro("quantity_returned"))
      .withColumn("fecha_devolucion", fecha_multiformato("return_date"))
      .withColumn("_versiones", F.count("*").over(Window.partitionBy("return_id")))
      .join(ref, "order_id", "left")
      .withColumn("devuelto_acumulado", F.sum("cantidad_devuelta").over(w_acum)))
dv = aplicar_reglas(dv, [
    ("SCHEMA_MISSING_FIELDS", F.col("return_id").isNull() | F.col("order_id").isNull()),
    ("DUP_CONFLICT",          F.col("_versiones") > 1),
    ("INVALID_DATE",          F.col("fecha_devolucion").isNull()),
    ("INVALID_QTY",           F.col("cantidad_devuelta").isNull() | (F.col("cantidad_devuelta") <= 0)),
    ("ORPHAN_ORDER",          F.col("estado_pedido").isNull()),
    ("RETURN_ON_CANCELLED",   F.col("estado_pedido") == "CANCELLED"),
    ("RETURN_QTY_EXCEEDS",    F.col("devuelto_acumulado") > F.col("cantidad_pedido")),
])
dev_ok = dv.filter("reason_code IS NULL").select(
    "return_id", "order_id", F.col("fecha_devolucion").alias("return_date"),
    F.col("cantidad_devuelta").alias("quantity_returned"), F.lower(F.trim("reason")).alias("reason"),
    (F.col("fecha_devolucion") < F.col("fecha_pedido")).alias("warn_return_before_order"),
    (F.col("estado_pedido") == "PENDING").alias("warn_return_on_pending"),
    "batch_id", "source_file", "record_hash", F.lit(RUN_SILVER).alias("run_id"))
escribir_por_lote(dev_ok, f"{ESQ_SILVER}.devoluciones", LOTE_01)
conciliacion.append(cerrar_fuente("devoluciones", LOTE_01, RUN_SILVER, b.count(), dev_ok.count(),
                                  dv.filter("reason_code IS NOT NULL"), dups, "return_id", orig, inicio))
print(conciliacion[-1])
display(spark.table(f"{ESQ_SILVER}.devoluciones").agg(
    F.sum(F.col("warn_return_before_order").cast("int")).alias("warn_return_before_order"),
    F.sum(F.col("warn_return_on_pending").cast("int")).alias("warn_return_on_pending")))

# COMMAND ----------

# =====================================================================
# PASO S7 - FACTURAS DE PROVEEDOR E INVENTARIO
# Problema: facturas con ';', coma decimal, dd/MM/yyyy y PAID/paid (y NO son ventas);
#           inventario con 4 stocks negativos y 22 reservas mayores al stock.
# Acción: facturas -> tabla propia tipada (nunca se suma a ventas); inventario -> NEGATIVE_STOCK a
#         cuarentena y available_qty = greatest(stock - reservado, 0) con WARN_OVER_RESERVED.
# Resultado esperado: facturas 300 = 300 + 0 + 0 ; inventario 240 = 236 + 4 + 0 ; 22 sobre-reservas.
# =====================================================================
inicio = datetime.datetime.now()
b = leer_bronze("facturas_proveedor", LOTE_01); orig = columnas_originales(b)
unicos, dups = separar_duplicados(b)
fc = (unicos.withColumn("monto", decimal_flexible("amount_local"))
            .withColumn("fecha_emision", fecha_multiformato("issued_at", ["dd/MM/yyyy", "yyyy-MM-dd"]))
            .withColumn("_versiones", F.count("*").over(Window.partitionBy("invoice_id"))))
fc = aplicar_reglas(fc, [
    ("SCHEMA_MISSING_FIELDS", F.col("invoice_id").isNull()),
    ("DUP_CONFLICT",          F.col("_versiones") > 1),
    ("INVALID_DATE",          F.col("fecha_emision").isNull()),
    ("NULL_AMOUNT",           F.col("monto").isNull()),
])
fac_ok = fc.filter("reason_code IS NULL").select(
    "invoice_id", "customer_ref", "order_reference", F.col("fecha_emision").alias("issued_date"),
    F.col("monto").alias("amount_local"), F.upper(F.trim("payment_state")).alias("payment_state"),
    "batch_id", "source_file", "record_hash", F.lit(RUN_SILVER).alias("run_id"))
escribir_por_lote(fac_ok, f"{ESQ_SILVER}.facturas_proveedor", LOTE_01)
conciliacion.append(cerrar_fuente("facturas_proveedor", LOTE_01, RUN_SILVER, b.count(), fac_ok.count(),
                                  fc.filter("reason_code IS NOT NULL"), dups, "invoice_id", orig, inicio))

inicio = datetime.datetime.now()
b = leer_bronze("inventario", LOTE_01); orig = columnas_originales(b)
unicos, dups = separar_duplicados(b)
pro_ok = spark.table(f"{ESQ_SILVER}.productos").select("product_id").withColumn("_pro", F.lit(True))
iv = (unicos.withColumn("stock", F.expr("try_cast(stock_qty AS INT)"))
            .withColumn("reservado", F.expr("try_cast(reserved_qty AS INT)"))
            .withColumn("_corte_txt", F.col("snapshot_date").cast("string"))
            .withColumn("fecha_corte", fecha_multiformato("_corte_txt"))
            .withColumn("_versiones", F.count("*").over(Window.partitionBy("product_id", "warehouse_id", "snapshot_date")))
            .join(pro_ok, "product_id", "left"))
iv = aplicar_reglas(iv, [
    ("SCHEMA_MISSING_FIELDS", F.col("product_id").isNull() | F.col("warehouse_id").isNull()),
    ("DUP_CONFLICT",          F.col("_versiones") > 1),
    ("INVALID_QTY",           F.col("stock").isNull() | F.col("reservado").isNull() | (F.col("reservado") < 0)),
    ("NEGATIVE_STOCK",        F.col("stock") < 0),
    ("ORPHAN_PRODUCT",        F.col("_pro").isNull()),
])
inv_ok = iv.filter("reason_code IS NULL").select(
    "product_id", F.upper(F.trim("warehouse_id")).alias("warehouse_id"), F.col("fecha_corte").alias("snapshot_date"),
    F.col("stock").alias("stock_qty"), F.col("reservado").alias("reserved_qty"),
    F.greatest(F.col("stock") - F.col("reservado"), F.lit(0)).alias("available_qty"),
    (F.col("reservado") > F.col("stock")).alias("warn_over_reserved"),
    "batch_id", "source_file", "record_hash", F.lit(RUN_SILVER).alias("run_id"))
escribir_por_lote(inv_ok, f"{ESQ_SILVER}.inventario", LOTE_01)
conciliacion.append(cerrar_fuente("inventario", LOTE_01, RUN_SILVER, b.count(), inv_ok.count(),
                                  iv.filter("reason_code IS NOT NULL"), dups, "product_id", orig, inicio))
print(conciliacion[-2]); print(conciliacion[-1])
print("Sobre-reservas:", spark.table(f"{ESQ_SILVER}.inventario").filter("warn_over_reserved").count())

# COMMAND ----------

# =====================================================================
# PASO S8 - PRUEBA OBLIGATORIA DE CONCILIACIÓN (Silver vs. línea base de la Fase A)
# Acción: comparar la última corrida SILVER de cada fuente con control.conciliacion_esperada.
# Resultado esperado: 7 filas LOTE_01 con cuadra = true y coincide_con_fase_a = true
#   (la fila de ordenes LOTE_02 aparecerá en la Fase D).
# =====================================================================
w_ult = Window.partitionBy("fuente", "batch_id").orderBy(F.desc("inicio_ts"))
real = (spark.table(f"{ESQ_CONTROL}.registro_lotes").filter("capa = 'SILVER'")
        .withColumn("_n", F.row_number().over(w_ult)).filter("_n = 1")
        .withColumn("fuente", F.regexp_replace("fuente", "_lote_0[12]$", ""))
        .select("fuente", "batch_id", "n_origen", "n_aceptados", "n_rechazados", "n_duplicados", "estado"))
esp = spark.table(f"{ESQ_CONTROL}.conciliacion_esperada").select(
    "fuente", "batch_id", *[F.col(c).alias(f"{c}_esperado") for c in
                            ["n_origen", "n_aceptados", "n_rechazados", "n_duplicados"]])
conc = (real.join(esp, ["fuente", "batch_id"], "left")
        .withColumn("cuadra", F.col("n_origen") == F.col("n_aceptados") + F.col("n_rechazados") + F.col("n_duplicados"))
        .withColumn("coincide_con_fase_a",
                    (F.col("n_aceptados") == F.col("n_aceptados_esperado")) &
                    (F.col("n_rechazados") == F.col("n_rechazados_esperado")) &
                    (F.col("n_duplicados") == F.col("n_duplicados_esperado"))))
display(conc.select("fuente", "batch_id", "n_origen", "n_aceptados", "n_rechazados", "n_duplicados",
                    "cuadra", "coincide_con_fase_a").orderBy("fuente", "batch_id"))

# COMMAND ----------

# =====================================================================
# PASO S9 - MÉTRICAS DE CALIDAD (rechazos y advertencias por regla)
# Acción: consolidar rechazos (cuarentena), descartes y advertencias por fuente/lote/reason_code
#         y guardarlos en control.metricas_calidad.
# Resultado esperado: la suma de RECHAZO por fuente coincide con n_rechazados de S8.
# =====================================================================
rech = (spark.table(f"{ESQ_SILVER}.cuarentena").groupBy("fuente", "batch_id", "reason_code").count()
        .withColumn("tipo", F.lit("RECHAZO")))
desc = (spark.table(f"{ESQ_SILVER}.descartes_duplicados").groupBy("fuente", "batch_id", "reason_code").count()
        .withColumn("tipo", F.lit("DESCARTE_DUP")))
def advertencias(tabla, fuente, columnas):
    t = spark.table(f"{ESQ_SILVER}.{tabla}")
    return [(fuente, r["batch_id"], c.upper(), r[c], "ADVERTENCIA")
            for r in t.groupBy("batch_id").agg(*[F.sum(F.col(c).cast("int")).alias(c) for c in columnas]).collect()
            for c in columnas]
adv = (advertencias("clientes", "clientes", ["warn_email_null"])
     + advertencias("pagos", "pagos", ["warn_paid_cancelled", "warn_pay_before_order"])
     + advertencias("devoluciones", "devoluciones", ["warn_return_before_order", "warn_return_on_pending"])
     + advertencias("inventario", "inventario", ["warn_over_reserved"])
     + advertencias("ordenes", "ordenes", ["warn_status_reversal"]))
adv_df = spark.createDataFrame(adv, "fuente string, batch_id string, reason_code string, count long, tipo string")
metricas = (rech.unionByName(desc).unionByName(adv_df)
            .withColumnRenamed("count", "filas").withColumn("run_id", F.lit(RUN_SILVER))
            .withColumn("calculado_ts", F.current_timestamp()))
guardar_control(metricas, "metricas_calidad")
display(metricas.orderBy("fuente", "tipo", F.desc("filas")))

# COMMAND ----------

# =====================================================================
# PASO S10 - TRAZA DE UN PEDIDO (insumo para la defensa) E IDEMPOTENCIA DE SILVER
# Problema: el informe pide seguir un pedido de punta a punta y demostrar que re-ejecutar no duplica.
# Acción: mostrar O000113 (sin_precio) en Bronze y cuarentena, y O000001 en Silver con sus pagos;
#         volver a procesar las órdenes del lote 01.
# Resultado esperado: segunda corrida 5006 = 4716 + 284 + 6 con MERGE 0 insertados / 0 actualizados;
#   silver.ordenes sigue con 4716 filas y la cuarentena de órdenes sigue con 284.
# =====================================================================
display(spark.table(f"{ESQ_BRONZE}.ordenes").filter("order_id = 'O000113'"))
display(spark.table(f"{ESQ_SILVER}.cuarentena").filter("clave_negocio = 'O000113'"))
display(spark.table(f"{ESQ_SILVER}.ordenes").filter("order_id = 'O000001'"))
display(spark.table(f"{ESQ_SILVER}.pagos").filter("order_id = 'O000001'"))

r2 = procesar_ordenes(LOTE_01, nuevo_run_id("SILVER"))
print(f"Re-ejecución: origen {r2[2]} = {r2[3]} + {r2[4]} + {r2[5]} | MERGE insertados {r2[7]}, actualizados {r2[8]}")
print("silver.ordenes:", spark.table(f"{ESQ_SILVER}.ordenes").count(),
      "| cuarentena órdenes:", spark.table(f"{ESQ_SILVER}.cuarentena").filter("fuente = 'ordenes_lote_01'").count())