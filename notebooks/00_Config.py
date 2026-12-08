# Databricks notebook source
# =====================================================================
# PASO 1 - CONFIGURACIÓN Y FUNCIONES AUXILIARES
# Acción: centralizar catálogo, volumen, rutas, lotes, tolerancias y funciones de lectura.
# =====================================================================
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import StructType
import os, zipfile, shutil

CATALOGO   = "workspace"                    
VOLUMEN    = "taller_retail"                # mismo nombre que usa GENERAR_PARQUET.py
NOMBRE_ZIP = "Taller_ETL_Databricks.zip"    # nombre exacto del ZIP que subiste al Volume

BASE        = f"/Volumes/{CATALOGO}/bronze/{VOLUMEN}"
ESQ_CONTROL = f"{CATALOGO}.control"

LOTE_01, LOTE_02       = "LOTE_01", "LOTE_02"
FECHA_VIGENCIA_LOTE_01 = "2026-12-01T00:00:00Z"   # el lote 01 no trae last_updated_at
FORMATOS_FECHA         = ["yyyy-MM-dd", "dd/MM/yyyy"]
TOLERANCIA_MONETARIA   = 0.01                     # USD

FUENTES: dict[str, dict] = {
    "ordenes_lote_01":    {"ruta": f"{BASE}/entrada_csv/ordenes_lote_01.csv",               "formato": "csv",     "sep": ",",  "filas_esperadas": 5006, "lote": LOTE_01},
    "facturas_proveedor": {"ruta": f"{BASE}/entrada_csv/facturas_proveedor_puntoycoma.csv", "formato": "csv",     "sep": ";",  "filas_esperadas": 300,  "lote": LOTE_01},
    "devoluciones":       {"ruta": f"{BASE}/entrada_csv/devoluciones.csv",                  "formato": "csv",     "sep": ",",  "filas_esperadas": 220,  "lote": LOTE_01},
    "clientes":           {"ruta": f"{BASE}/entrada_json/clientes.jsonl",                   "formato": "json",    "sep": None, "filas_esperadas": 502,  "lote": LOTE_01},
    "pagos":              {"ruta": f"{BASE}/entrada_json/pagos.jsonl",                      "formato": "json",    "sep": None, "filas_esperadas": 4600, "lote": LOTE_01},
    "productos":          {"ruta": f"{BASE}/entrada_parquet/productos.parquet",             "formato": "parquet", "sep": None, "filas_esperadas": 80,   "lote": LOTE_01},
    "inventario":         {"ruta": f"{BASE}/entrada_parquet/inventario.parquet",            "formato": "parquet", "sep": None, "filas_esperadas": 240,  "lote": LOTE_01},
    "ordenes_lote_02":    {"ruta": f"{BASE}/incremental/ordenes_cambios_lote_02.jsonl",     "formato": "json",    "sep": None, "filas_esperadas": 153,  "lote": LOTE_02},
}
FUENTES_PARQUET_CSV: dict[str, str] = {
    "productos":  f"{BASE}/entrada_parquet_fuente/productos_fuente.csv",
    "inventario": f"{BASE}/entrada_parquet_fuente/inventario_fuente.csv",
}

def quitar_bom(df):
    # Los CSV vienen en UTF-8 con BOM; si el primer encabezado queda como '\ufefforder_id' se corrige
    return df.toDF(*[c.replace("\ufeff", "").strip() for c in df.columns])

def leer_crudo(nombre):
    # Lee SIN inferir tipos (todo texto) para conservar el valor original tal como llegó
    f = FUENTES[nombre]
    if f["formato"] == "csv":
        df = (spark.read.format("csv").option("header", True).option("sep", f["sep"])
              .option("encoding", "UTF-8").option("inferSchema", False).option("mode", "PERMISSIVE")
              .load(f["ruta"]))
    elif f["formato"] == "json":
        df = spark.read.option("primitivesAsString", True).option("mode", "PERMISSIVE").json(f["ruta"])
    else:
        df = spark.read.parquet(f["ruta"])
    return quitar_bom(df)

def aplanar(df):
    # contact.email -> contact_email (JSON anidado a columnas planas)
    cols = []
    def recorrer(esquema, ruta):
        for campo in esquema.fields:
            r = f"{ruta}.{campo.name}" if ruta else campo.name
            if isinstance(campo.dataType, StructType):
                recorrer(campo.dataType, r)
            else:
                cols.append(F.col(r).alias(r.replace(".", "_")))
    recorrer(df.schema, None)
    return df.select(cols)

def patron(columna):
    # Máscara de formato: '02/09/2026' -> '99/99/9999', 'sin_precio' -> 'aaa_aaaaaa'
    c = F.col(columna).cast("string")
    return F.when(c.isNull(), F.lit("<NULL>")).otherwise(
        F.regexp_replace(F.regexp_replace(c, "[0-9]", "9"), "[A-Za-z]", "a"))

def fecha_multiformato(columna, formatos=None):
    # Prueba cada formato en orden; si ninguno sirve devuelve NULL (no lanza error)
    formatos = formatos or FORMATOS_FECHA
    return F.coalesce(*[F.to_date(F.expr(f"try_to_timestamp(trim(`{columna}`), '{fmt}')")) for fmt in formatos])

def decimal_flexible(columna):
    # Acepta punto o coma decimal; texto no numérico -> NULL
    return F.expr(f"try_cast(replace(trim(`{columna}`), ',', '.') AS DECIMAL(18,2))")

def entero_seguro(columna):
    return F.expr(f"try_cast(trim(`{columna}`) AS INT)")

def guardar_control(df, tabla):
    # Tablas de metadatos (no históricas): se reemplazan en cada ejecución de la Fase A
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(f"{ESQ_CONTROL}.{tabla}"))
    print(f"Guardado {ESQ_CONTROL}.{tabla}")

print("Catálogo:", CATALOGO, "| Ruta base:", BASE)

# COMMAND ----------

# =====================================================================
# 00_Config - CELDA 2: FUNCIONES DE CARGA Y BITÁCORA (se usan en Bronze, Silver e Incremental)
# Problema: cada capa necesita registrar conteos por lote y evitar cargar dos veces el mismo archivo.
# Acción: funciones únicas para huella SHA-256, bitácora (control.registro_lotes) e ingesta Bronze.
# Resultado esperado: solo define funciones; no escribe nada.
# =====================================================================
import uuid, hashlib, datetime

TABLAS_BRONZE: dict[str, str] = {
    "ordenes_lote_01":    "ordenes",
    "ordenes_lote_02":    "ordenes_cambios",   # esquema distinto (last_updated_at, promotion_code)
    "clientes":           "clientes",
    "pagos":              "pagos",
    "devoluciones":       "devoluciones",
    "facturas_proveedor": "facturas_proveedor",
    "productos":          "productos",
    "inventario":         "inventario",
}
ESQ_BRONZE = f"{CATALOGO}.bronze"
ESQ_SILVER = f"{CATALOGO}.silver"
ESQ_GOLD   = f"{CATALOGO}.gold"
COLUMNAS_TECNICAS = ["source_file", "batch_id", "ingest_ts", "run_id", "source_sha256", "record_hash"]

def sha256_archivo(ruta):
    h = hashlib.sha256()
    with open(ruta, "rb") as fh:
        for bloque in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(bloque)
    return h.hexdigest()

def huella_fuente(ruta):
    # Archivo -> SHA-256 del archivo; carpeta Parquet -> SHA-256 de los hashes de sus partes (ordenadas)
    if os.path.isdir(ruta):
        partes = sorted(os.path.join(ruta, a) for a in os.listdir(ruta) if a.endswith(".parquet"))
        return hashlib.sha256("".join(sha256_archivo(p) for p in partes).encode()).hexdigest()
    return sha256_archivo(ruta)

def nuevo_run_id(capa):
    return f"{capa}_{datetime.datetime.now():%Y%m%d_%H%M%S}_{uuid.uuid4().hex[:6]}"

ESQUEMA_REGISTRO = ("run_id string, batch_id string, fuente string, source_file string, capa string, "
                    "n_origen long, n_aceptados long, n_rechazados long, n_duplicados long, "
                    "n_insertados long, n_actualizados long, estado string, mensaje string, "
                    "inicio_ts timestamp, fin_ts timestamp")

def registrar_lote(run_id, batch_id, fuente, source_file, capa, n_origen=0, n_aceptados=0, n_rechazados=0,
                   n_duplicados=0, n_insertados=None, n_actualizados=None, estado="OK", mensaje=None, inicio_ts=None):
    # Bitácora append-only: nunca se borra ni se reescribe
    fila = [(run_id, batch_id, fuente, source_file, capa, n_origen, n_aceptados, n_rechazados, n_duplicados,
             n_insertados, n_actualizados, estado, mensaje, inicio_ts or datetime.datetime.now(),
             datetime.datetime.now())]
    (spark.createDataFrame(fila, ESQUEMA_REGISTRO)
          .write.format("delta").mode("append").saveAsTable(f"{ESQ_CONTROL}.registro_lotes"))

def ingerir_bronze(fuente, run_id):
    """Copia fiel del archivo a Delta (todo texto en CSV/JSON) + 6 columnas técnicas. Solo APPEND."""
    f       = FUENTES[fuente]
    tabla   = f"{ESQ_BRONZE}.{TABLAS_BRONZE[fuente]}"
    archivo = f["ruta"].replace(BASE + "/", "")
    inicio  = datetime.datetime.now()
    try:
        huella = huella_fuente(f["ruta"])
        if spark.catalog.tableExists(tabla):
            previo = (spark.table(tabla).filter(F.col("source_sha256") == huella)
                           .select("run_id").limit(1).collect())
            if previo:
                registrar_lote(run_id, f["lote"], fuente, archivo, "BRONZE", estado="OMITIDO_YA_INGERIDO",
                               mensaje=f"Mismo SHA-256 ya cargado en {previo[0]['run_id']}", inicio_ts=inicio)
                return (fuente, tabla, 0, "OMITIDO_YA_INGERIDO")
            mismo_archivo = spark.table(tabla).filter(F.col("source_file") == archivo).limit(1).count() > 0
        else:
            mismo_archivo = False

        crudo = leer_crudo(fuente)                       # sin inferir tipos; JSON conserva su anidación
        originales = crudo.columns
        df_b = (crudo
            .withColumn("source_file",   F.lit(archivo))
            .withColumn("batch_id",      F.lit(f["lote"]))
            .withColumn("ingest_ts",     F.current_timestamp())
            .withColumn("run_id",        F.lit(run_id))
            .withColumn("source_sha256", F.lit(huella))
            .withColumn("record_hash",   F.sha2(F.to_json(F.struct(*[F.col(c) for c in originales])), 256)))
        n = df_b.count()
        (df_b.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(tabla))
        msg = ("ARCHIVO_MODIFICADO: mismo nombre con otro SHA-256, se agrega como nueva versión"
               if mismo_archivo else None)
        registrar_lote(run_id, f["lote"], fuente, archivo, "BRONZE", n_origen=n, n_aceptados=n,
                       mensaje=msg, inicio_ts=inicio)
        return (fuente, tabla, n, "OK")
    except Exception as e:
        registrar_lote(run_id, f["lote"], fuente, archivo, "BRONZE", estado="ERROR",
                       mensaje=str(e)[:500], inicio_ts=inicio)
        raise

print("Funciones listas:", ["huella_fuente", "nuevo_run_id", "registrar_lote", "ingerir_bronze"])

# COMMAND ----------

# =====================================================================
# 00_Config - CELDA 3: FUNCIONES COMPARTIDAS DE SILVER (las usan 03_Silver y 04_Incremental)
# Problema: las reglas de calidad deben aplicarse igual en el lote 01 y en el lote 02.
# Acción: funciones únicas para leer Bronze por lote, separar duplicados, asignar reason_code,
#         escribir cuarentena/descartes sin duplicar y procesar órdenes con MERGE.
# Resultado esperado: solo define funciones; no escribe nada.
# =====================================================================
from delta.tables import DeltaTable

VENTANA_FECHAS   = ("2026-01-01", "2026-12-02")
DOMINIO_ESTADOS  = ["PENDING", "DELIVERED", "CANCELLED"]
CONTRATO_ORDENES = ["order_id", "customer_id", "product_id", "order_date", "quantity", "unit_price",
                    "currency", "status", "channel", "source_system", "last_updated_at", "promotion_code"]
OBLIGATORIOS_ORDENES = ["order_id", "customer_id", "product_id", "order_date", "quantity", "unit_price", "status"]

def leer_bronze(fuente, batch_id):
    # Última versión cargada de cada archivo del lote (si un archivo se modificó, Bronze guarda ambas)
    t = spark.table(f"{ESQ_BRONZE}.{TABLAS_BRONZE[fuente]}").filter(F.col("batch_id") == batch_id)
    ultima = t.groupBy("source_file").agg(F.max("ingest_ts").alias("ingest_ts"))
    return t.join(ultima, ["source_file", "ingest_ts"])

def columnas_originales(df):
    return [c for c in df.columns if c not in COLUMNAS_TECNICAS]

def separar_duplicados(df):
    # Duplicado exacto = mismo record_hash dentro del lote; se conserva 1 y el resto va a descartes
    w = Window.partitionBy("record_hash").orderBy("ingest_ts", "source_file")
    marcado = df.withColumn("_n", F.row_number().over(w))
    return marcado.filter("_n = 1").drop("_n"), marcado.filter("_n > 1").drop("_n")

def aplicar_reglas(df, reglas):
    # reglas = [(reason_code, condición)] en orden de prioridad -> reason_codes (todas) y reason_code (la 1ra)
    todas = F.array(*[F.when(cond, F.lit(codigo)) for codigo, cond in reglas])
    return (df.withColumn("reason_codes", F.filter(todas, lambda x: x.isNotNull()))
              .withColumn("reason_code", F.expr("try_element_at(reason_codes, 1)")))

def escribir_por_lote(df, tabla, batch_id, fuente=None):
    # Reemplaza SOLO las filas de ese lote (y fuente) -> re-ejecutar no duplica. Nunca DROP.
    cond = f"batch_id = '{batch_id}'" + (f" AND fuente = '{fuente}'" if fuente else "")
    if spark.catalog.tableExists(tabla):
        df.write.format("delta").mode("overwrite").option("replaceWhere", cond).saveAsTable(tabla)
    else:
        df.write.format("delta").mode("append").saveAsTable(tabla)

def a_cuarentena(df, fuente, batch_id, run_id, clave, originales):
    return df.select(
        F.lit(fuente).alias("fuente"), F.lit(batch_id).alias("batch_id"), F.lit(run_id).alias("run_id"),
        "source_file", "record_hash", F.col(clave).cast("string").alias("clave_negocio"),
        "reason_code", "reason_codes",
        F.to_json(F.struct(*[F.col(c) for c in originales])).alias("registro_original"),
        F.current_timestamp().alias("cuarentena_ts"), F.lit("PENDIENTE").alias("estado_revision"))

def a_descartes(df, fuente, batch_id, run_id, clave, originales):
    return df.select(
        F.lit(fuente).alias("fuente"), F.lit(batch_id).alias("batch_id"), F.lit(run_id).alias("run_id"),
        "source_file", "record_hash", F.col(clave).cast("string").alias("clave_negocio"),
        F.lit("DUP_EXACT").alias("reason_code"),
        F.to_json(F.struct(*[F.col(c) for c in originales])).alias("registro_original"),
        F.current_timestamp().alias("descartado_ts"))

def cerrar_fuente(fuente, batch_id, run_id, n_origen, aceptados, rechazados, duplicados, clave, originales,
                  inicio, n_ins=None, n_act=None):
    # Escribe cuarentena y descartes del lote y deja la fila de conciliación en la bitácora
    escribir_por_lote(a_cuarentena(rechazados, fuente, batch_id, run_id, clave, originales),
                      f"{ESQ_SILVER}.cuarentena", batch_id, fuente)
    escribir_por_lote(a_descartes(duplicados, fuente, batch_id, run_id, clave, originales),
                      f"{ESQ_SILVER}.descartes_duplicados", batch_id, fuente)
    n_rech, n_dup = rechazados.count(), duplicados.count()
    cuadra = n_origen == aceptados + n_rech + n_dup
    registrar_lote(run_id, batch_id, fuente, None, "SILVER", n_origen=n_origen, n_aceptados=aceptados,
                   n_rechazados=n_rech, n_duplicados=n_dup, n_insertados=n_ins, n_actualizados=n_act,
                   estado="OK" if cuadra else "ERROR",
                   mensaje=None if cuadra else "N_origen != aceptados + rechazados + duplicados",
                   inicio_ts=inicio)
    return (fuente, batch_id, n_origen, aceptados, n_rech, n_dup, cuadra)

def estandarizar_ordenes(df):
    # Tipifica sin perder el valor original; funciona para lote 01 (CSV) y lote 02 (JSON con columnas extra)
    for c in CONTRATO_ORDENES:
        if c not in df.columns:
            df = df.withColumn(c, F.lit(None).cast("string"))
    return (df
        .withColumn("fecha_pedido",    fecha_multiformato("order_date"))
        .withColumn("cantidad",        entero_seguro("quantity"))
        .withColumn("precio",          decimal_flexible("unit_price"))
        .withColumn("estado",          F.upper(F.trim("status")))
        .withColumn("fecha_vigencia",  F.coalesce(F.expr("try_to_timestamp(last_updated_at)"),
                                                  F.to_timestamp(F.lit(FECHA_VIGENCIA_LOTE_01)))))

def pedidos_referencia():
    # Pedidos que EXISTEN en el origen del LOTE_01 (aunque estén en cuarentena), 1 versión por order_id.
    # Pagos y devoluciones llegan solo en el LOTE_01, por eso se validan contra el estado del pedido
    # en ese mismo lote. Así el resultado es determinista: no depende de si el lote 02 ya se procesó,
    # y un cambio del lote 02 en cuarentena nunca altera la validación de otra fuente.
    todas = estandarizar_ordenes(leer_bronze("ordenes_lote_01", LOTE_01).filter(F.col("order_id").isNotNull()))
    w = Window.partitionBy("order_id").orderBy(F.desc("fecha_vigencia"), F.desc("ingest_ts"))
    return (todas.withColumn("_n", F.row_number().over(w)).filter("_n = 1")
                 .select("order_id", F.col("cantidad").alias("cantidad_pedido"),
                         F.col("estado").alias("estado_pedido"), "fecha_pedido"))

def procesar_ordenes(batch_id, run_id):
    inicio = datetime.datetime.now()
    fuente = "ordenes_lote_01" if batch_id == LOTE_01 else "ordenes_lote_02"
    b = leer_bronze(fuente, batch_id)
    originales = columnas_originales(b)
    n_origen = b.count()
    unicos, duplicados = separar_duplicados(b)

    # Conflicto: mismo order_id con contenido distinto dentro del lote -> todas las versiones a cuarentena
    w_id = Window.partitionBy("order_id")
    o = estandarizar_ordenes(unicos).withColumn("_versiones", F.count("*").over(w_id))
    extras = [c for c in originales if c not in CONTRATO_ORDENES]          # p. ej. unknown_field
    cli_ok = spark.table(f"{ESQ_SILVER}.clientes").select("customer_id").withColumn("_cli", F.lit(True))
    pro_ok = spark.table(f"{ESQ_SILVER}.productos").select("product_id").withColumn("_pro", F.lit(True))
    o = o.join(cli_ok, "customer_id", "left").join(pro_ok, "product_id", "left")

    falta = F.lit(False)
    for c in OBLIGATORIOS_ORDENES:
        falta = falta | F.col(c).isNull()
    desconocido = F.lit(False)
    for c in extras:
        desconocido = desconocido | F.col(c).isNotNull()

    o = aplicar_reglas(o, [
        ("SCHEMA_MISSING_FIELDS", falta),
        ("SCHEMA_UNKNOWN_FIELD",  desconocido),
        ("DUP_CONFLICT",          F.col("_versiones") > 1),
        ("INVALID_DATE",          F.col("fecha_pedido").isNull()),
        ("OUT_OF_RANGE_DATE",     ~F.col("fecha_pedido").between(*VENTANA_FECHAS)),
        ("INVALID_PRICE",         F.col("precio").isNull() | (F.col("precio") <= 0)),
        ("INVALID_QTY",           F.col("cantidad").isNull() | (F.col("cantidad") == 0)),
        ("NEGATIVE_QTY",          F.col("cantidad") < 0),
        ("INVALID_STATUS",        ~F.col("estado").isin(DOMINIO_ESTADOS)),
        ("ORPHAN_CUSTOMER",       F.col("_cli").isNull()),
        ("ORPHAN_PRODUCT",        F.col("_pro").isNull()),
    ])
    rechazados = o.filter(F.col("reason_code").isNotNull())
    aceptados = (o.filter(F.col("reason_code").isNull()).select(
        "order_id", "customer_id", "product_id",
        F.col("fecha_pedido").alias("order_date"),
        F.col("cantidad").alias("quantity"),
        F.col("precio").alias("unit_price"),
        (F.col("cantidad") * F.col("precio")).cast("decimal(18,2)").alias("amount"),
        F.upper(F.trim("currency")).alias("currency"),
        F.col("estado").alias("status"),
        F.upper(F.trim("channel")).alias("channel"),
        F.trim("source_system").alias("source_system"),
        F.trim("promotion_code").alias("promotion_code"),
        "fecha_vigencia", "batch_id", "source_file", "record_hash",
        F.lit(run_id).alias("run_id")))
    n_acept = aceptados.count()

    # MERGE por order_id: gana la mayor fecha_vigencia; igual -> sin cambio; menor -> se ignora
    tabla = f"{ESQ_SILVER}.ordenes"
    aceptados.createOrReplaceTempView("ordenes_entrantes")
    spark.sql(f"""
        MERGE INTO {tabla} t
        USING ordenes_entrantes s
        ON t.order_id = s.order_id
        WHEN MATCHED AND s.fecha_vigencia > t.fecha_vigencia THEN UPDATE SET
            t.customer_id = s.customer_id, t.product_id = s.product_id, t.order_date = s.order_date,
            t.quantity = s.quantity, t.unit_price = s.unit_price, t.amount = s.amount,
            t.currency = s.currency, t.status_anterior = t.status, t.status = s.status,
            t.warn_status_reversal = (t.status = 'CANCELLED' AND s.status = 'DELIVERED'),
            t.channel = s.channel, t.source_system = s.source_system, t.promotion_code = s.promotion_code,
            t.fecha_vigencia = s.fecha_vigencia, t.batch_id = s.batch_id, t.source_file = s.source_file,
            t.record_hash = s.record_hash, t.run_id = s.run_id, t.silver_ts = current_timestamp()
        WHEN NOT MATCHED THEN INSERT
            (order_id, customer_id, product_id, order_date, quantity, unit_price, amount, currency, status,
             status_anterior, warn_status_reversal, channel, source_system, promotion_code, fecha_vigencia,
             batch_id, source_file, record_hash, run_id, silver_ts)
        VALUES
            (s.order_id, s.customer_id, s.product_id, s.order_date, s.quantity, s.unit_price, s.amount,
             s.currency, s.status, NULL, false, s.channel, s.source_system, s.promotion_code,
             s.fecha_vigencia, s.batch_id, s.source_file, s.record_hash, s.run_id, current_timestamp())
    """)
    m = DeltaTable.forName(spark, tabla).history(1).select("operationMetrics").first()[0]
    n_ins, n_act = int(m.get("numTargetRowsInserted", 0)), int(m.get("numTargetRowsUpdated", 0))
    return cerrar_fuente(fuente, batch_id, run_id, n_origen, n_acept, rechazados, duplicados,
                         "order_id", originales, inicio, n_ins, n_act) + (n_ins, n_act)

print("Funciones Silver listas:", ["leer_bronze", "separar_duplicados", "aplicar_reglas", "escribir_por_lote",
                                   "cerrar_fuente", "estandarizar_ordenes", "pedidos_referencia", "procesar_ordenes"])