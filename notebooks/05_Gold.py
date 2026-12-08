# Databricks notebook source
# MAGIC %run ./00_Config

# COMMAND ----------

# =====================================================================
# PASO G2 - DIMENSIONES (cliente, producto, fecha)
# Problema: el dashboard necesita filtrar por cliente/ciudad/segmento, producto/categoría y tiempo.
# Acción: construir dimensiones desde Silver (solo registros válidos). Gold es derivado: se reconstruye
#         completo en cada corrida (overwrite de Gold, nunca de Bronze), por eso es idempotente.
# Resultado esperado: dim_cliente 500, dim_producto 80, dim_fecha = días entre la fecha mínima y máxima
#   de todos los hechos.
# =====================================================================
RUN_GOLD = nuevo_run_id("GOLD")
MESES = ["Enero", "Febrero", "Marzo", "Abril", "Mayo", "Junio", "Julio", "Agosto",
         "Septiembre", "Octubre", "Noviembre", "Diciembre"]

def guardar_gold(df, tabla, comentario):
    (df.withColumn("gold_run_id", F.lit(RUN_GOLD))
       .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(f"{ESQ_GOLD}.{tabla}"))
    spark.sql(f"COMMENT ON TABLE {ESQ_GOLD}.{tabla} IS '{comentario}'")
    print(f"{ESQ_GOLD}.{tabla}: {spark.table(f'{ESQ_GOLD}.{tabla}').count()} filas")

def fecha_key(col):
    return F.date_format(col, "yyyyMMdd").cast("int")

s_ord = spark.table(f"{ESQ_SILVER}.ordenes")
s_pag = spark.table(f"{ESQ_SILVER}.pagos")
s_dev = spark.table(f"{ESQ_SILVER}.devoluciones")
s_inv = spark.table(f"{ESQ_SILVER}.inventario")
s_fac = spark.table(f"{ESQ_SILVER}.facturas_proveedor")

guardar_gold(spark.table(f"{ESQ_SILVER}.clientes").select(
    "customer_id", "name", "city", "country", "segment", "signup_date", "warn_email_null"),
    "dim_cliente", "Clientes válidos (1 fila por customer_id)")

guardar_gold(spark.table(f"{ESQ_SILVER}.productos").select(
    "product_id", "product_name", "category", "unit_price_usd", "cost_usd", "active"),
    "dim_producto", "Catálogo de productos")

limites = (s_ord.select(F.col("order_date").alias("f"))
           .union(s_pag.select(F.col("event_date").alias("f")))
           .union(s_dev.select(F.col("return_date").alias("f")))
           .union(s_inv.select(F.col("snapshot_date").alias("f")))
           .union(s_fac.select(F.col("issued_date").alias("f")))
           .agg(F.min("f").alias("ini"), F.max("f").alias("fin")))
dim_fecha = (limites.select(F.explode(F.sequence("ini", "fin")).alias("fecha"))
    .select(fecha_key(F.col("fecha")).alias("fecha_key"), "fecha",
            F.year("fecha").alias("anio"), F.quarter("fecha").alias("trimestre"),
            F.month("fecha").alias("mes"),
            F.element_at(F.array(*[F.lit(m) for m in MESES]), F.month("fecha")).alias("nombre_mes"),
            F.date_format("fecha", "yyyy-MM").alias("anio_mes"),
            F.dayofmonth("fecha").alias("dia"), F.dayofweek("fecha").alias("dia_semana")))
guardar_gold(dim_fecha, "dim_fecha", "Calendario")

# COMMAND ----------

# =====================================================================
# PASO G3 - HECHO DE VENTAS (1 fila por pedido válido)
# Problema: hay que separar pedido registrado, pagado, entregado y cancelado, y no mezclar facturas
#           de proveedor con ventas.
# Acción: grano = order_id (versión vigente de silver.ordenes). Se agregan pagos y devoluciones del pedido.
#   venta_bruta = amount si DELIVERED; devolucion_valorizada = unidades devueltas aceptadas * unit_price
#   (solo DELIVERED); venta_neta = bruta - devoluciones; es_pagado = no CANCELLED y >= 1 pago APPROVED;
#   recaudo_aprobado = suma de pagos APPROVED (NO se iguala a la venta: en los datos nunca coinciden).
# Resultado esperado: 4814 filas (= silver.ordenes).
# =====================================================================
pag_x_pedido = s_pag.groupBy("order_id").agg(
    F.count("*").alias("intentos_pago"),
    F.sum((F.col("gateway_response") == "APPROVED").cast("int")).alias("pagos_aprobados"),
    F.sum(F.when(F.col("gateway_response") == "APPROVED", F.col("amount"))).cast("decimal(18,2)").alias("recaudo_aprobado"))
dev_x_pedido = s_dev.groupBy("order_id").agg(
    F.sum("quantity_returned").alias("unidades_devueltas"),
    F.max(F.col("warn_return_before_order").cast("int")).cast("boolean").alias("warn_return_before_order"))

fact_ventas = (s_ord.join(pag_x_pedido, "order_id", "left").join(dev_x_pedido, "order_id", "left")
    .fillna({"intentos_pago": 0, "pagos_aprobados": 0, "unidades_devueltas": 0})
    .withColumn("recaudo_aprobado", F.coalesce("recaudo_aprobado", F.lit(0).cast("decimal(18,2)")))
    .withColumn("es_entregado", F.col("status") == "DELIVERED")
    .withColumn("es_cancelado", F.col("status") == "CANCELLED")
    .withColumn("es_pagado", (F.col("status") != "CANCELLED") & (F.col("pagos_aprobados") > 0))
    .withColumn("venta_bruta", F.when(F.col("es_entregado"), F.col("amount")).otherwise(F.lit(0)).cast("decimal(18,2)"))
    .withColumn("devolucion_valorizada",
                F.when(F.col("es_entregado"), F.col("unidades_devueltas") * F.col("unit_price"))
                 .otherwise(F.lit(0)).cast("decimal(18,2)"))
    .withColumn("venta_neta", (F.col("venta_bruta") - F.col("devolucion_valorizada")).cast("decimal(18,2)"))
    .withColumn("warn_paid_cancelled", F.col("es_cancelado") & (F.col("pagos_aprobados") > 0))
    .withColumn("warn_return_before_order", F.coalesce("warn_return_before_order", F.lit(False)))
    .select("order_id", "customer_id", "product_id", fecha_key(F.col("order_date")).alias("fecha_key"),
            "order_date", "status", "channel", "promotion_code", "quantity", "unit_price",
            F.col("amount").alias("importe_registrado"), "es_entregado", "es_cancelado", "es_pagado",
            "intentos_pago", "pagos_aprobados", "recaudo_aprobado", "unidades_devueltas",
            "venta_bruta", "devolucion_valorizada", "venta_neta",
            "warn_status_reversal", "warn_paid_cancelled", "warn_return_before_order", "batch_id"))
guardar_gold(fact_ventas, "fact_ventas", "1 fila por pedido válido; venta bruta/neta solo DELIVERED")

# COMMAND ----------

# =====================================================================
# PASO G4 - HECHOS DE PAGOS, DEVOLUCIONES, INVENTARIO Y FACTURAS DE PROVEEDOR
# Problema: cada proceso tiene su propio grano; mezclarlos en una sola tabla duplicaría importes.
# Acción: fact_pagos (1 fila por intento), fact_devoluciones (1 por devolución aceptada),
#         fact_inventario (1 por producto/bodega/corte), fact_facturas_proveedor (separada de ventas).
#         pedido_valido marca si el pago/devolución pertenece a un pedido de fact_ventas.
# Resultado esperado: 4531 pagos, 134 devoluciones, 236 inventario, 300 facturas.
# =====================================================================
validos = s_ord.select("order_id", F.col("status").alias("status_pedido"), "unit_price").withColumn("pedido_valido", F.lit(True))

guardar_gold(s_pag.join(validos, "order_id", "left").select(
    "payment_id", "order_id", fecha_key(F.col("event_date")).alias("fecha_key"), "event_ts", "method",
    "provider", "gateway_response", "amount", F.coalesce("pedido_valido", F.lit(False)).alias("pedido_valido"),
    "status_pedido",
    ((F.col("gateway_response") == "APPROVED") & (F.col("status_pedido") == "CANCELLED")).alias("warn_paid_cancelled"),
    "warn_pay_before_order"), "fact_pagos", "1 fila por intento de pago")

guardar_gold(s_dev.join(validos, "order_id", "left").select(
    "return_id", "order_id", fecha_key(F.col("return_date")).alias("fecha_key"), "return_date", "reason",
    "quantity_returned", F.coalesce("pedido_valido", F.lit(False)).alias("pedido_valido"), "status_pedido",
    F.when(F.col("status_pedido") == "DELIVERED", F.col("quantity_returned") * F.col("unit_price"))
     .otherwise(F.lit(0)).cast("decimal(18,2)").alias("devolucion_valorizada"),
    "warn_return_before_order", "warn_return_on_pending"), "fact_devoluciones", "1 fila por devolución aceptada")

guardar_gold(s_inv.select(
    "product_id", "warehouse_id", fecha_key(F.col("snapshot_date")).alias("fecha_key"), "snapshot_date",
    "stock_qty", "reserved_qty", "available_qty", "warn_over_reserved"), "fact_inventario", "Stock por producto/bodega/corte")

guardar_gold(s_fac.select(
    "invoice_id", "customer_ref", "order_reference", fecha_key(F.col("issued_date")).alias("fecha_key"),
    "issued_date", "amount_local", "payment_state"),
    "fact_facturas_proveedor", "Facturas de proveedor: NO son ventas, nunca se suman a venta")

# COMMAND ----------

# =====================================================================
# PASO G5 - INDICADORES (resumen, mensual y calidad)
# Problema: los KPI deben ser reproducibles y tener una sola definición (glosario de la Fase A).
# Acción: kpi_resumen (1 fila), kpi_mensual (mes x canal) y kpi_calidad (tasa de rechazo por fuente/lote).
# Resultado esperado: valores de G6 iguales a Silver; tasa de rechazo de calidad = rechazados / origen.
# =====================================================================
fv = spark.table(f"{ESQ_GOLD}.fact_ventas")
fp = spark.table(f"{ESQ_GOLD}.fact_pagos")
kpi_resumen = (fv.agg(
        F.count("*").alias("pedidos_registrados"),
        F.sum(F.col("es_entregado").cast("int")).alias("pedidos_entregados"),
        F.sum(F.col("es_cancelado").cast("int")).alias("pedidos_cancelados"),
        F.sum((F.col("status") == "PENDING").cast("int")).alias("pedidos_pendientes"),
        F.sum(F.col("es_pagado").cast("int")).alias("pedidos_pagados"),
        F.sum("venta_bruta").alias("venta_bruta"),
        F.sum("devolucion_valorizada").alias("devoluciones_valorizadas"),
        F.sum("venta_neta").alias("venta_neta"),
        F.sum("recaudo_aprobado").alias("recaudo_aprobado"))
    .crossJoin(fp.agg((F.sum((F.col("gateway_response") == "DECLINED").cast("int")) / F.count("*"))
                      .cast("decimal(6,4)").alias("tasa_rechazo_pagos"),
                      F.sum(F.col("warn_paid_cancelled").cast("int")).alias("pagos_aprobados_en_cancelados")))
    .crossJoin(spark.table(f"{ESQ_GOLD}.fact_facturas_proveedor")
               .agg(F.sum("amount_local").alias("monto_facturado_proveedor")))
    .crossJoin(spark.table(f"{ESQ_GOLD}.fact_inventario").agg(F.sum("available_qty").alias("stock_disponible"))))
guardar_gold(kpi_resumen, "kpi_resumen", "KPI globales")

kpi_mensual = (fv.join(spark.table(f"{ESQ_GOLD}.dim_fecha"), "fecha_key")
    .groupBy("anio_mes", "nombre_mes", "channel").agg(
        F.count("*").alias("pedidos_registrados"),
        F.sum(F.col("es_entregado").cast("int")).alias("pedidos_entregados"),
        F.sum(F.col("es_pagado").cast("int")).alias("pedidos_pagados"),
        F.sum("venta_bruta").alias("venta_bruta"),
        F.sum("devolucion_valorizada").alias("devoluciones_valorizadas"),
        F.sum("venta_neta").alias("venta_neta"),
        F.sum("recaudo_aprobado").alias("recaudo_aprobado")))
guardar_gold(kpi_mensual, "kpi_mensual", "KPI por mes y canal")

w_ult = Window.partitionBy("fuente", "batch_id").orderBy(F.desc("inicio_ts"))
kpi_calidad = (spark.table(f"{ESQ_CONTROL}.registro_lotes").filter("capa = 'SILVER'")
    .withColumn("_n", F.row_number().over(w_ult)).filter("_n = 1")
    .select("fuente", "batch_id", "n_origen", "n_aceptados", "n_rechazados", "n_duplicados",
            (F.col("n_rechazados") / F.col("n_origen")).cast("decimal(6,4)").alias("tasa_rechazo_calidad"),
            (F.col("n_origen") == F.col("n_aceptados") + F.col("n_rechazados") + F.col("n_duplicados")).alias("cuadra")))
guardar_gold(kpi_calidad, "kpi_calidad", "Cobertura y rechazo por fuente y lote")
display(spark.table(f"{ESQ_GOLD}.kpi_resumen"))

# COMMAND ----------

# =====================================================================
# PASO G6 - CONCILIACIÓN MONETARIA SILVER vs GOLD (exigida por el enunciado)
# Problema: hay que demostrar igualdad de importes entre Silver y Gold bajo la misma definición.
# Acción: recalcular cada métrica directamente desde Silver y comparar con Gold;
#         tolerancia documentada TOLERANCIA_MONETARIA = 0.01 USD.
# Resultado esperado: todas las filas con estado OK (diferencia 0.00).
# =====================================================================
ent = s_ord.filter("status = 'DELIVERED'")
silver_vals = {
    "pedidos_registrados":      s_ord.count(),
    "venta_bruta":              ent.agg(F.sum("amount")).first()[0],
    "devoluciones_valorizadas": (s_dev.join(ent.select("order_id", "unit_price"), "order_id")
                                 .agg(F.sum(F.col("quantity_returned") * F.col("unit_price"))).first()[0]),
    "recaudo_aprobado":         (s_pag.join(s_ord.select("order_id"), "order_id")
                                 .filter("gateway_response = 'APPROVED'").agg(F.sum("amount")).first()[0]),
    "monto_facturado_proveedor": s_fac.agg(F.sum("amount_local")).first()[0],
}
silver_vals["venta_neta"] = silver_vals["venta_bruta"] - silver_vals["devoluciones_valorizadas"]
g = spark.table(f"{ESQ_GOLD}.kpi_resumen").first().asDict()
filas_cg = [(m, float(silver_vals[m]), float(g[m]), round(abs(float(silver_vals[m]) - float(g[m])), 2),
             "OK" if abs(float(silver_vals[m]) - float(g[m])) <= TOLERANCIA_MONETARIA else "DIFERENCIA")
            for m in silver_vals]
df_cg = (spark.createDataFrame(filas_cg, "metrica string, valor_silver double, valor_gold double, "
                                         "diferencia double, estado string")
         .withColumn("tolerancia", F.lit(TOLERANCIA_MONETARIA)).withColumn("run_id", F.lit(RUN_GOLD))
         .withColumn("calculado_ts", F.current_timestamp()))
df_cg.write.format("delta").mode("append").saveAsTable(f"{ESQ_CONTROL}.conciliacion_silver_gold")
display(df_cg)

# COMMAND ----------

# =====================================================================
# PASO G7 - TRAZA DE PEDIDOS DE PUNTA A PUNTA (para el informe y la defensa)
# Acción: O000001 (pedido normal con pagos que no cuadran) y un pedido CANCELLED -> DELIVERED del lote 02,
#         mostrados en Bronze -> Silver -> Gold.
# Resultado esperado: el mismo order_id visible en cada capa con su record_hash, batch_id y valores.
# =====================================================================
pedido_lote02 = (spark.table(f"{ESQ_SILVER}.ordenes").filter("warn_status_reversal")
                 .orderBy("order_id").select("order_id").first()[0])
for pid in ["O000001", pedido_lote02]:
    print(f"==================== {pid}")
    display(spark.table(f"{ESQ_BRONZE}.ordenes").filter(F.col("order_id") == pid)
            .select("order_id", "order_date", "quantity", "unit_price", "status", "batch_id", "source_file", "record_hash"))
    if spark.catalog.tableExists(f"{ESQ_BRONZE}.ordenes_cambios"):
        display(spark.table(f"{ESQ_BRONZE}.ordenes_cambios").filter(F.col("order_id") == pid)
                .select("order_id", "status", "last_updated_at", "promotion_code", "batch_id", "record_hash"))
    display(spark.table(f"{ESQ_SILVER}.ordenes").filter(F.col("order_id") == pid)
            .select("order_id", "order_date", "quantity", "unit_price", "amount", "status", "status_anterior",
                    "warn_status_reversal", "fecha_vigencia", "batch_id"))
    display(spark.table(f"{ESQ_GOLD}.fact_ventas").filter(F.col("order_id") == pid))