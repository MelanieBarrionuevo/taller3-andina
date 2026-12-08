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
# PASO 2 - ESTRUCTURA EN UNITY CATALOG
# Problema: los datos necesitan un lugar gobernado por capa.
# Acción: crear esquemas bronze, silver, gold y control (metadatos) y el Volume de archivos.
# =====================================================================
esquemas = {
    "bronze":  "Datos crudos tal como llegan + source_file, batch_id, ingest_ts",
    "silver":  "Datos conformados, cuarentena y descartes por duplicidad",
    "gold":    "Modelo analítico: hechos, dimensiones e indicadores",
    "control": "Metadatos: contratos, diccionario, matriz de reglas, registro de lotes",
}
for esquema, comentario in esquemas.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{esquema} COMMENT '{comentario}'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.{VOLUMEN} COMMENT 'Archivos fuente Retail Andino 360'")

display(spark.sql(f"SHOW SCHEMAS IN {CATALOGO}"))
print("Volume listo:", BASE)

# COMMAND ----------

# =====================================================================
# PASO 3 - DESCOMPRIMIR EL ZIP DENTRO DEL VOLUME (conservando subcarpetas)
# Problema: las fuentes llegan en un ZIP con carpetas
# Acción: extraer cada archivo a BASE quitando la carpeta raíz 'taller_etl_avanzado/'.
#         Si un archivo ya existe NO se sobrescribe (preserva la evidencia original).
# =====================================================================
ruta_zip = f"{BASE}/{NOMBRE_ZIP}"
copiados, omitidos = 0, 0
with zipfile.ZipFile(ruta_zip) as z:
    for miembro in z.infolist():
        if miembro.is_dir():
            continue
        relativo = miembro.filename.split("/", 1)[1] if miembro.filename.startswith("taller_etl_avanzado/") else miembro.filename
        destino = f"{BASE}/{relativo}"
        if os.path.exists(destino):
            omitidos += 1
            continue
        os.makedirs(os.path.dirname(destino), exist_ok=True)
        with z.open(miembro) as origen, open(destino, "wb") as salida:
            shutil.copyfileobj(origen, salida)
        copiados += 1
print(f"Extraídos: {copiados} | Ya existían (omitidos): {omitidos}")

# COMMAND ----------

# =====================================================================
# PASO 4 - VERIFICAR QUE ESTÁN TODOS LOS ARCHIVOS
# =====================================================================
esperados = [f["ruta"] for f in FUENTES.values() if f["formato"] != "parquet"] \
          + list(FUENTES_PARQUET_CSV.values()) + [f"{BASE}/GENERAR_PARQUET.py"]
faltantes = [r for r in esperados if not os.path.exists(r)]
for r in esperados:
    print("OK      " if r not in faltantes else "FALTA   ", r.replace(BASE, ""))
assert not faltantes, "Faltan archivos: revisa el PASO 3"

# COMMAND ----------

# =====================================================================
# VISTA PREVIA DEL CONTENIDO CRUDO DE CADA ARCHIVO
# Problema: antes de leer con Spark hay que ver el archivo "tal cual" (BOM, separador, fin de línea, anidamiento).
# Acción: mostrar las primeras líneas con repr() para que se vean caracteres ocultos (\ufeff, \r\n).
# Resultado esperado: CSV con BOM (\ufeff) y CRLF (\r\n); facturas con ';' y coma decimal;
#                     JSONL con objetos anidados (contact, address, payment, gateway).
# =====================================================================
import itertools

for nombre, f in FUENTES.items():
    # productos/inventario todavía no son Parquet: se muestra su CSV de origen
    ruta = f["ruta"] if f["formato"] != "parquet" else FUENTES_PARQUET_CSV[nombre]
    print(f"\n===== {nombre}  ({ruta.replace(BASE + '/', '')})")
    with open(ruta, "r", encoding="utf-8", newline="") as fh:
        for linea in itertools.islice(fh, 10):
            print(repr(linea[:220]))

# COMMAND ----------

# =====================================================================
# PASO 5 - GENERAR LAS FUENTES PARQUET (lógica de GENERAR_PARQUET.py)
# Problema: productos e inventario deben consumirse como Parquet, pero llegan como CSV.
# Acción: convertir CSV -> Parquet UNA sola vez. Si ya existe un Parquet válido no se regenera
#         (el overwrite solo se ejecuta cuando no hay Parquet; así la fuente queda estable).
#         Nota: en Volumes serverless el modo 'errorifexists' no está soportado.
# =====================================================================
def parquet_valido(ruta):
    # Existe la carpeta Y tiene al menos un archivo .parquet (evita carpetas vacías de un intento fallido)
    return os.path.isdir(ruta) and any(a.endswith(".parquet") for a in os.listdir(ruta))

for nombre, ruta_csv in FUENTES_PARQUET_CSV.items():
    destino = FUENTES[nombre]["ruta"]
    if parquet_valido(destino):
        print(f"{nombre}: ya existe, no se regenera")
    else:
        df_csv = quitar_bom(spark.read.option("header", True).option("inferSchema", True).csv(ruta_csv))
        df_csv.write.mode("overwrite").parquet(destino)
        print(f"{nombre}: Parquet generado")
    df_pq = spark.read.parquet(destino)
    print(f"   {df_pq.count()} filas | tipos: {df_pq.dtypes}")

# COMMAND ----------

# =====================================================================
# PASO 6 - INVENTARIO TÉCNICO DE FUENTES (separador, codificación, fin de línea, filas)
# Problema: el enunciado exige registrar separador, codificación y conteos de cada fuente.
# Acción: inspeccionar los bytes de cada archivo y contar filas con Spark.
# =====================================================================
def inspeccionar_bytes(ruta):
    if os.path.isdir(ruta):
        return ("binario (Parquet)", "N/A")
    with open(ruta, "rb") as fh:
        contenido = fh.read()
    bom = contenido.startswith(b"\xef\xbb\xbf")
    fin = "CRLF" if b"\r\n" in contenido else "LF"
    try:
        contenido.decode("utf-8"); cod = "UTF-8"
    except UnicodeDecodeError:
        cod = "NO UTF-8"
    return (cod + (" con BOM" if bom else ""), fin)

filas_inv = []
for nombre, f in FUENTES.items():
    df = leer_crudo(nombre)
    n = df.count()
    cod, fin = inspeccionar_bytes(f["ruta"])
    filas_inv.append((nombre, f["formato"].upper(), f["ruta"].replace(BASE + "/", ""), f["sep"] or "N/A",
                      cod, fin, len(df.columns), ", ".join(df.columns), n, f["filas_esperadas"],
                      n == f["filas_esperadas"], f["lote"]))

df_inventario = spark.createDataFrame(filas_inv,
    "fuente string, formato string, ruta_relativa string, separador string, codificacion string, fin_linea string, "
    "n_columnas int, columnas string, filas_leidas long, filas_esperadas long, coincide boolean, batch_id string")
display(df_inventario)
print("Total filas leídas:", sum(r[8] for r in filas_inv), "(esperado 11101)")
guardar_control(df_inventario, "inventario_fuentes")

# COMMAND ----------

# =====================================================================
# PASO 7 - PERFILADO GENÉRICO POR COLUMNA (todas las fuentes)
# Problema: hay que conocer nulos, nulos lógicos, cardinalidad y valores frecuentes antes de definir reglas.
# Acción: perfilar cada columna (JSON anidado se aplana primero).
# Resultado esperado: tabla control.perfilado_columnas con una fila por fuente-columna.
# =====================================================================
NULOS_LOGICOS = ["", "null", "none", "nan", "n/a", "na"]

def perfilar(nombre):
    df = aplanar(leer_crudo(nombre))
    total = df.count()
    filas = []
    for c in df.columns:
        col = F.col(f"`{c}`").cast("string")
        r = df.agg(
            F.sum(F.when(col.isNull(), 1).otherwise(0)).alias("nulos"),
            F.sum(F.when(F.lower(F.trim(col)).isin(NULOS_LOGICOS), 1).otherwise(0)).alias("nulos_logicos"),
            F.countDistinct(col).alias("distintos"),
            F.min(F.length(col)).alias("long_min"),
            F.max(F.length(col)).alias("long_max"),
        ).first()
        top = df.groupBy(F.coalesce(col, F.lit("<NULL>")).alias("v")).count().orderBy(F.desc("count"), F.asc("v")).limit(5).collect()
        filas.append((nombre, c, total, int(r["nulos"] or 0), int(r["nulos_logicos"] or 0), int(r["distintos"]),
                      r["long_min"], r["long_max"], " | ".join(f"'{t['v']}':{t['count']}" for t in top)))
    return filas

filas_perfil = []
for nombre in FUENTES:
    filas_perfil += perfilar(nombre)

df_perfil = spark.createDataFrame(filas_perfil,
    "fuente string, columna string, filas long, nulos long, nulos_logicos long, distintos long, "
    "long_min int, long_max int, top5_valores string")
display(df_perfil)
guardar_control(df_perfil, "perfilado_columnas")

# COMMAND ----------

# =====================================================================
# PASO 8 - HALLAZGOS EN ÓRDENES LOTE 01
# =====================================================================
ord1 = leer_crudo("ordenes_lote_01")
ord1_p = (ord1
    .withColumn("fecha",    fecha_multiformato("order_date"))
    .withColumn("precio",   decimal_flexible("unit_price"))
    .withColumn("cantidad", entero_seguro("quantity"))
    .withColumn("estado",   F.upper(F.trim("status"))))

print("8.1 Patrones de order_date / unit_price / quantity")
display(ord1.groupBy(patron("order_date").alias("patron_fecha")).count().orderBy(F.desc("count")))
display(ord1.groupBy(patron("unit_price").alias("patron_precio")).count().orderBy(F.desc("count")))
display(ord1.groupBy(F.col("quantity")).count().orderBy("quantity"))

print("8.2 ¿Las fechas con barra son dd/MM o MM/dd?")
partes = (ord1.filter(F.col("order_date").contains("/"))
              .select(F.split(F.col("order_date"), "/").getItem(0).cast("int").alias("p1"),
                      F.split(F.col("order_date"), "/").getItem(1).cast("int").alias("p2")))
display(partes.agg(F.count("*").alias("fechas_con_barra"),
                   F.sum(F.when(F.col("p1") > 12, 1).otherwise(0)).alias("primera_parte_mayor_12"),
                   F.sum(F.when(F.col("p2") > 12, 1).otherwise(0)).alias("segunda_parte_mayor_12")))
# Si la 1ra parte supera 12 y la 2da nunca, el formato es dd/MM/yyyy (las ambiguas se resuelven igual)

print("8.3 Duplicados: exactos vs conflictos de clave")
dup = ord1.groupBy("order_id").agg(
    F.count("*").alias("apariciones"),
    F.countDistinct(F.sha2(F.to_json(F.struct(*ord1.columns)), 256)).alias("versiones_distintas"))
display(dup.filter("apariciones > 1"))   # versiones_distintas = 1 -> duplicado físico exacto

print("8.4 Variantes de status (comillas para ver espacios)")
display(ord1.groupBy(F.concat(F.lit("'"), F.col("status"), F.lit("'")).alias("status_original"),
                     F.upper(F.trim("status")).alias("status_normalizado")).count())

print("8.5 Resumen de anomalías (sin duplicados)")
display(ord1_p.dropDuplicates().agg(
    F.count("*").alias("filas_unicas"),
    F.sum(F.when(F.col("order_date").contains("/"), 1).otherwise(0)).alias("fecha_dd_MM_corregible"),
    F.sum(F.when(F.col("fecha").isNull(), 1).otherwise(0)).alias("fecha_invalida"),
    F.sum(F.when(F.col("unit_price").contains(","), 1).otherwise(0)).alias("precio_coma_corregible"),
    F.sum(F.when(F.col("precio").isNull(), 1).otherwise(0)).alias("precio_invalido"),
    F.sum(F.when(F.col("cantidad") == 0, 1).otherwise(0)).alias("cantidad_cero"),
    F.sum(F.when(F.col("cantidad") < 0, 1).otherwise(0)).alias("cantidad_negativa"),
    F.sum(F.when(~F.col("estado").isin("PENDING", "DELIVERED", "CANCELLED"), 1).otherwise(0)).alias("estado_fuera_dominio")))

# COMMAND ----------

# =====================================================================
# PASO 9 - INTEGRIDAD REFERENCIAL (claves huérfanas)
# =====================================================================
cli  = aplanar(leer_crudo("clientes"))
pro  = leer_crudo("productos")
pag  = aplanar(leer_crudo("pagos"))
dev  = leer_crudo("devoluciones")
fac  = leer_crudo("facturas_proveedor")
inv  = leer_crudo("inventario")
ord2 = aplanar(leer_crudo("ordenes_lote_02"))
ids_ordenes = ord1.select("order_id").union(ord2.select("order_id")).distinct()

def huerfanos(df, fk, ref, pk, relacion):
    con_valor = df.filter(F.col(fk).isNotNull())
    anti = con_valor.join(ref.select(F.col(pk).alias(fk)).distinct(), on=fk, how="left_anti")
    ejemplos = [r[fk] for r in anti.groupBy(fk).count().orderBy(F.desc("count")).limit(3).collect()]
    return (relacion, df.count(), df.count() - con_valor.count(), anti.count(), ", ".join(ejemplos))

filas_ri = [
    huerfanos(ord1, "customer_id",     cli, "customer_id", "ordenes_lote_01.customer_id -> clientes"),
    huerfanos(ord1, "product_id",      pro, "product_id",  "ordenes_lote_01.product_id -> productos"),
    huerfanos(ord2, "customer_id",     cli, "customer_id", "ordenes_lote_02.customer_id -> clientes"),
    huerfanos(ord2, "product_id",      pro, "product_id",  "ordenes_lote_02.product_id -> productos"),
    huerfanos(pag,  "order_id",        ids_ordenes, "order_id", "pagos.order_id -> ordenes"),
    huerfanos(dev,  "order_id",        ids_ordenes, "order_id", "devoluciones.order_id -> ordenes"),
    huerfanos(fac,  "order_reference", ids_ordenes, "order_id", "facturas.order_reference -> ordenes"),
    huerfanos(fac,  "customer_ref",    cli, "customer_id", "facturas.customer_ref -> clientes"),
    huerfanos(inv,  "product_id",      pro, "product_id",  "inventario.product_id -> productos"),
]
df_ri = spark.createDataFrame(filas_ri, "relacion string, filas long, fk_nula long, huerfanos long, ejemplos string")
display(df_ri)
guardar_control(df_ri, "integridad_referencial")

# COMMAND ----------

# =====================================================================
# PASO 10 - LOTE INCREMENTAL 02 (esquema variable, altas, cambios)
# =====================================================================
print("Columnas nuevas vs lote 01:", sorted(set(ord2.columns) - set(ord1.columns)))
print("Columnas del lote 01 ausentes:", sorted(set(ord1.columns) - set(ord2.columns)))

obligatorias = ["order_id", "customer_id", "product_id", "order_date", "quantity", "unit_price",
                "currency", "status", "channel", "source_system", "last_updated_at"]
falta_obligatoria = F.greatest(*[F.col(c).isNull().cast("int") for c in obligatorias]) == 1
campo_desconocido = F.col("unknown_field").isNotNull()

ids1 = ord1.select("order_id").distinct().withColumn("existe_en_lote_01", F.lit(True))
ord2_c = (ord2.join(ids1, "order_id", "left")
    .withColumn("tipo_evento", F.when(F.col("existe_en_lote_01"), "CAMBIO").otherwise("ALTA"))
    .withColumn("anomalia_esquema", F.when(campo_desconocido, "SCHEMA_UNKNOWN_FIELD")
                                     .when(falta_obligatoria, "SCHEMA_MISSING_FIELDS")))
display(ord2_c.groupBy("tipo_evento", "anomalia_esquema").count())
display(ord2_c.filter(F.col("anomalia_esquema").isNotNull()))
display(ord2.groupBy("last_updated_at").count())

print("¿Qué columnas cambian en los CAMBIOS? (comparación con lote 01)")
comunes = [c for c in ord1.columns if c != "order_id"]
j = ord2.alias("n").join(ord1.dropDuplicates().alias("o"), "order_id")
display(j.select([F.sum(F.when(F.trim(F.col(f"n.{c}")) != F.trim(F.col(f"o.{c}")), 1).otherwise(0)).alias(c)
                  for c in comunes]))
print("Transiciones de estado (normalizadas)")
display(j.groupBy(F.upper(F.trim(F.col("o.status"))).alias("estado_lote_01"),
                  F.upper(F.trim(F.col("n.status"))).alias("estado_lote_02")).count())

# COMMAND ----------

# =====================================================================
# PASO 11 - PAGOS
# =====================================================================
pag_p = (pag.withColumn("monto", decimal_flexible("payment_amount"))
            .withColumn("fecha_evento", F.to_date(F.expr("try_to_timestamp(substring(event_time, 1, 10), 'yyyy-MM-dd')"))))
display(pag_p.groupBy("gateway_response").agg(F.count("*").alias("eventos"),
        F.sum(F.when(F.col("monto").isNull(), 1).otherwise(0)).alias("monto_nulo")))
display(pag_p.groupBy("order_id").count().groupBy(F.col("count").alias("eventos_por_pedido"))
             .count().orderBy("eventos_por_pedido"))

importe = ord1_p.dropDuplicates(["order_id"]).select(
    "order_id", "estado", F.col("fecha").alias("fecha_pedido"),
    (F.col("cantidad") * F.col("precio")).alias("importe_pedido"))
aprob = pag_p.filter("gateway_response = 'APPROVED'").groupBy("order_id").agg(F.sum("monto").alias("monto_aprobado"))
display(aprob.join(importe, "order_id").agg(
    F.count("*").alias("pedidos_con_pago_aprobado"),
    F.sum(F.when(F.abs(F.col("monto_aprobado") - F.col("importe_pedido")) <= TOLERANCIA_MONETARIA, 1)
           .otherwise(0)).alias("monto_coincide_con_importe")))

pj = pag_p.join(importe, "order_id", "left")
display(pj.agg(
    F.sum(F.when((F.col("gateway_response") == "APPROVED") & (F.col("estado") == "CANCELLED"), 1).otherwise(0)).alias("aprobado_en_pedido_cancelado"),
    F.sum(F.when(F.col("fecha_evento") < F.col("fecha_pedido"), 1).otherwise(0)).alias("pago_antes_del_pedido")))

# COMMAND ----------

# =====================================================================
# PASO 12 - DEVOLUCIONES (validez de negocio)
# Resultado esperado: ORPHAN_ORDER 3, RETURN_ON_CANCELLED 56, RETURN_QTY_EXCEEDS 27, ACEPTABLE 134
#   advertencias entre las aceptables: 68 con fecha anterior al pedido, 45 sobre pedidos PENDING.
# =====================================================================
ref_ped = ord1_p.dropDuplicates(["order_id"]).select(
    "order_id", F.col("cantidad").alias("cantidad_pedido"), "estado", F.col("fecha").alias("fecha_pedido"))
w_acum = (Window.partitionBy("order_id").orderBy("return_date", "return_id")
                .rowsBetween(Window.unboundedPreceding, Window.currentRow))
dev_p = (dev
    .withColumn("cantidad_devuelta", entero_seguro("quantity_returned"))
    .withColumn("fecha_devolucion", fecha_multiformato("return_date", ["yyyy-MM-dd"]))
    .join(ref_ped, "order_id", "left")
    .withColumn("devuelto_acumulado", F.sum("cantidad_devuelta").over(w_acum))
    .withColumn("clasificacion",
        F.when(F.col("estado").isNull(), "ORPHAN_ORDER")
         .when(F.col("estado") == "CANCELLED", "RETURN_ON_CANCELLED")
         .when(F.col("devuelto_acumulado") > F.col("cantidad_pedido"), "RETURN_QTY_EXCEEDS")
         .otherwise("ACEPTABLE")))
display(dev_p.groupBy("clasificacion").agg(
    F.count("*").alias("filas"),
    F.sum(F.when(F.col("fecha_devolucion") < F.col("fecha_pedido"), 1).otherwise(0)).alias("warn_fecha_antes_pedido"),
    F.sum(F.when(F.col("estado") == "PENDING", 1).otherwise(0)).alias("warn_pedido_pending")))

# COMMAND ----------

# =====================================================================
# PASO 13 - FACTURAS DE PROVEEDOR, CLIENTES E INVENTARIO
# Resultado esperado:
#   facturas: 300 montos válidos tras coma->punto; 0 coincidencias de cliente y 0 de monto con el pedido
#             -> evidencia de que una factura NO es una venta; PAID/paid se unifican.
#   clientes: 502 filas, 500 únicos, 18 emails nulos, ciudades con espacios/mayúsculas.
#   inventario: 4 stocks negativos, 22 sobre-reservas (reserved > stock).
# =====================================================================
fac_p = (fac.withColumn("monto", decimal_flexible("amount_local"))
            .withColumn("fecha_emision", fecha_multiformato("issued_at", ["dd/MM/yyyy"]))
            .withColumn("estado_pago", F.upper(F.trim("payment_state"))))
ped = ord1_p.dropDuplicates(["order_id"]).select(
    F.col("order_id").alias("order_reference"), F.col("customer_id").alias("cliente_del_pedido"),
    (F.col("cantidad") * F.col("precio")).alias("importe_pedido"))
display(fac_p.join(ped, "order_reference", "left").agg(
    F.count("*").alias("facturas"),
    F.sum(F.when(F.col("monto").isNull(), 1).otherwise(0)).alias("monto_invalido"),
    F.sum(F.when(F.col("fecha_emision").isNull(), 1).otherwise(0)).alias("fecha_invalida"),
    F.countDistinct("order_reference").alias("pedidos_referenciados"),
    F.sum(F.when(F.col("customer_ref") == F.col("cliente_del_pedido"), 1).otherwise(0)).alias("cliente_coincide"),
    F.sum(F.when(F.abs(F.col("monto") - F.col("importe_pedido")) <= TOLERANCIA_MONETARIA, 1).otherwise(0)).alias("monto_coincide")))
display(fac_p.groupBy("payment_state", "estado_pago").count())

display(cli.agg(F.count("*").alias("filas"), F.countDistinct("customer_id").alias("clientes_unicos"),
                F.sum(F.when(F.col("contact_email").isNull(), 1).otherwise(0)).alias("email_nulo")))
display(cli.groupBy(F.concat(F.lit("'"), F.col("address_city"), F.lit("'")).alias("ciudad_original"),
                    F.initcap(F.trim("address_city")).alias("ciudad_normalizada")).count().orderBy("ciudad_normalizada"))

display(inv.agg(F.count("*").alias("filas"),
    F.countDistinct("product_id", "warehouse_id", "snapshot_date").alias("claves_unicas"),
    F.sum(F.when(F.col("stock_qty") < 0, 1).otherwise(0)).alias("stock_negativo"),
    F.sum(F.when((F.col("stock_qty") >= 0) & (F.col("reserved_qty") > F.col("stock_qty")), 1).otherwise(0)).alias("sobre_reserva")))
display(inv.filter("stock_qty < 0"))

# COMMAND ----------

# =====================================================================
# PASO 14 - CONTRATOS DE DATOS (granularidad, claves, periodicidad, destino)
# =====================================================================
contratos = [
    ("ordenes_lote_01", "entrada_csv/ordenes_lote_01.csv", "CSV", ",", "UTF-8 con BOM, CRLF", 5006,
     "1 fila = 1 pedido de un solo producto (pedido = línea)", "order_id", "customer_id->clientes; product_id->productos",
     "Carga inicial única (LOTE_01)", "bronze.ordenes", "silver.ordenes"),
    ("ordenes_lote_02", "incremental/ordenes_cambios_lote_02.jsonl", "JSON Lines", "N/A", "UTF-8", 153,
     "1 fila = 1 evento con el estado completo de un pedido", "order_id + last_updated_at", "customer_id->clientes; product_id->productos",
     "Incremental por lote (supuesto: diario)", "bronze.ordenes_cambios", "silver.ordenes (MERGE)"),
    ("clientes", "entrada_json/clientes.jsonl", "JSON Lines anidado", "N/A", "UTF-8", 502,
     "1 fila = 1 cliente (estado actual)", "customer_id", "-", "Snapshot", "bronze.clientes", "silver.clientes"),
    ("pagos", "entrada_json/pagos.jsonl", "JSON Lines anidado", "N/A", "UTF-8", 4600,
     "1 fila = 1 intento de pago en la pasarela (un pedido puede tener varios)", "payment_id", "order_id->ordenes",
     "Eventos (append)", "bronze.pagos", "silver.pagos"),
    ("devoluciones", "entrada_csv/devoluciones.csv", "CSV", ",", "UTF-8 con BOM, CRLF", 220,
     "1 fila = 1 evento de devolución parcial o total", "return_id", "order_id->ordenes",
     "Eventos (append)", "bronze.devoluciones", "silver.devoluciones"),
    ("facturas_proveedor", "entrada_csv/facturas_proveedor_puntoycoma.csv", "CSV", ";", "UTF-8 con BOM, CRLF", 300,
     "1 fila = 1 factura de proveedor (NO es venta al cliente)", "invoice_id", "order_reference y customer_ref: solo informativas",
     "Eventos (append)", "bronze.facturas_proveedor", "silver.facturas_proveedor"),
    ("productos", "entrada_parquet/productos.parquet", "Parquet (desde CSV)", "N/A", "binario", 80,
     "1 fila = 1 producto", "product_id", "-", "Snapshot maestro", "bronze.productos", "silver.productos"),
    ("inventario", "entrada_parquet/inventario.parquet", "Parquet (desde CSV)", "N/A", "binario", 240,
     "1 fila = stock de 1 producto en 1 bodega en 1 fecha de corte", "product_id + warehouse_id + snapshot_date",
     "product_id->productos", "Snapshot diario", "bronze.inventario", "silver.inventario"),
]
df_contratos = spark.createDataFrame(contratos,
    "fuente string, archivo string, formato string, separador string, codificacion string, filas_esperadas int, "
    "granularidad string, clave_natural string, claves_foraneas string, periodicidad string, tabla_bronze string, tabla_silver string")
display(df_contratos)
guardar_control(df_contratos, "contrato_fuentes")

# COMMAND ----------

# =====================================================================
# PASO 15 - DICCIONARIO DE DATOS
# Columnas técnicas agregadas en Bronze a TODAS las fuentes: source_file, batch_id, ingest_ts, record_hash
# =====================================================================
D = [
 # fuente, columna, tipo_origen, tipo_silver, nulable, rol, descripcion, observacion_perfilado
 ("TODAS","source_file","-","STRING","NO","Trazabilidad","Ruta del archivo de origen (_metadata.file_path)","Agregada en Bronze"),
 ("TODAS","batch_id","-","STRING","NO","Trazabilidad","Lote de carga: LOTE_01 / LOTE_02","Agregada en Bronze"),
 ("TODAS","ingest_ts","-","TIMESTAMP","NO","Trazabilidad","Momento de la ingesta","Agregada en Bronze"),
 ("TODAS","record_hash","-","STRING","NO","Trazabilidad","SHA-256 del registro original","Detecta duplicados exactos"),
 ("ordenes","order_id","STRING","STRING","NO","PK","Identificador del pedido","6 IDs repetidos por duplicado físico"),
 ("ordenes","customer_id","STRING","STRING","NO","FK clientes","Cliente que compra","60 filas C99999 huérfanas"),
 ("ordenes","product_id","STRING","STRING","NO","FK productos","Producto vendido","39 filas P9999 huérfanas"),
 ("ordenes","order_date","STRING","DATE","NO","-","Fecha del pedido","yyyy-MM-dd (4507), dd/MM/yyyy (450), 'fecha_desconocida' (49)"),
 ("ordenes","quantity","STRING","INT","NO","-","Unidades pedidas (>0)","0 (56), -2 (36); lote 02 trae 'dos'"),
 ("ordenes","unit_price","STRING","DECIMAL(18,2)","NO","-","Precio unitario USD (>0)","Coma decimal (94), 'sin_precio' (44); coincide con catálogo"),
 ("ordenes","currency","STRING","STRING","NO","-","Moneda","Solo USD"),
 ("ordenes","status","STRING","STRING","NO","-","PENDING / DELIVERED / CANCELLED","Variantes ' delivered ' y 'delivered'"),
 ("ordenes","channel","STRING","STRING","NO","-","WEB / APP / STORE","Sin anomalías"),
 ("ordenes","source_system","STRING","STRING","NO","-","Sistema origen","Solo POS_A"),
 ("ordenes","last_updated_at","STRING","TIMESTAMP","SI (lote 01)","Precedencia","Momento del cambio (solo lote 02)","Lote 01 usa vigencia implícita 2026-12-01"),
 ("ordenes","promotion_code","STRING","STRING","SI","-","Código de promoción (columna nueva lote 02)","Solo en los 51 cambios: 'FINDE'"),
 ("ordenes","unknown_field","STRING","(no se publica)","SI","-","Campo fuera de contrato","1 fila: 'schema_drift' -> cuarentena"),
 ("clientes","customer_id","STRING","STRING","NO","PK","Identificador del cliente","2 duplicados exactos (C00003, C00013)"),
 ("clientes","name","STRING","STRING","NO","-","Nombre","Sintético"),
 ("clientes","contact.email","STRING","STRING","SI","-","Email","18 nulos (se aceptan con advertencia)"),
 ("clientes","contact.phone","STRING","STRING","SI","-","Teléfono","Sin anomalías"),
 ("clientes","address.city","STRING","STRING","NO","Dim ciudad","Ciudad","16 con espacios/mayúsculas -> trim + initcap"),
 ("clientes","address.country","STRING","STRING","NO","-","País","Solo EC"),
 ("clientes","signup_at","STRING","DATE","NO","-","Fecha de registro","2024-03-16 a 2026-08-28"),
 ("clientes","segment","STRING","STRING","NO","-","retail / VIP / B2B","Sin anomalías"),
 ("pagos","payment_id","STRING","STRING","NO","PK","Intento de pago","Único"),
 ("pagos","order_id","STRING","STRING","NO","FK ordenes","Pedido pagado","30 huérfanos O999999"),
 ("pagos","event_time","STRING","TIMESTAMP","NO","-","Momento del evento (UTC)","2026-09-01 a 2026-12-05"),
 ("pagos","payment.method","STRING","STRING","NO","-","cash / transfer / card","Sin anomalías"),
 ("pagos","payment.amount","DOUBLE","DECIMAL(18,2)","NO","-","Monto del intento","39 nulos"),
 ("pagos","payment.currency","STRING","STRING","NO","-","Moneda","Solo USD"),
 ("pagos","gateway.provider","STRING","STRING","NO","-","Pasarela A / B","Sin anomalías"),
 ("pagos","gateway.response","STRING","STRING","NO","-","APPROVED / DECLINED","3071 / 1529"),
 ("devoluciones","return_id","STRING","STRING","NO","PK","Evento de devolución","Único"),
 ("devoluciones","order_id","STRING","STRING","NO","FK ordenes","Pedido devuelto","3 huérfanos O999999"),
 ("devoluciones","return_date","STRING","DATE","NO","-","Fecha de devolución","114 anteriores a la fecha del pedido"),
 ("devoluciones","quantity_returned","STRING","INT","NO","-","Unidades devueltas (parcial)","1 a 3; 35 superan lo pedido"),
 ("devoluciones","reason","STRING","STRING","NO","-","damaged / changed_mind / wrong_item","Sin anomalías"),
 ("facturas_proveedor","invoice_id","STRING","STRING","NO","PK","Factura del proveedor","Única"),
 ("facturas_proveedor","customer_ref","STRING","STRING","NO","Informativa","Referencia de cliente","Nunca coincide con el cliente del pedido"),
 ("facturas_proveedor","order_reference","STRING","STRING","NO","Informativa","Referencia de pedido","289 distintas en 300 facturas"),
 ("facturas_proveedor","issued_at","STRING","DATE","NO","-","Fecha de emisión dd/MM/yyyy","Sin inválidas"),
 ("facturas_proveedor","amount_local","STRING","DECIMAL(18,2)","NO","-","Monto con coma decimal","Nunca coincide con el importe del pedido"),
 ("facturas_proveedor","payment_state","STRING","STRING","NO","-","PAID / PENDING / REJECTED","PAID y paid -> PAID"),
 ("productos","product_id","STRING","STRING","NO","PK","Producto","80 únicos"),
 ("productos","product_name","STRING","STRING","NO","-","Nombre","-"),
 ("productos","category","STRING","STRING","NO","-","Categoría","4 categorías"),
 ("productos","unit_price_usd","DOUBLE","DECIMAL(18,2)","NO","-","Precio de lista","Igual al precio de las órdenes válidas"),
 ("productos","cost_usd","DOUBLE","DECIMAL(18,2)","NO","-","Costo","-"),
 ("productos","active","BOOLEAN","BOOLEAN","NO","-","Activo","Todos True"),
 ("inventario","product_id","STRING","STRING","NO","PK/FK","Producto","Sin huérfanos"),
 ("inventario","warehouse_id","STRING","STRING","NO","PK","Bodega UIO / GYE / CUE","-"),
 ("inventario","snapshot_date","DATE","DATE","NO","PK","Fecha de corte","Solo 2026-12-01"),
 ("inventario","stock_qty","INT","INT","NO","-","Stock físico","4 negativos (-4)"),
 ("inventario","reserved_qty","INT","INT","NO","-","Stock reservado","22 casos con reservado > stock"),
]
df_dic = spark.createDataFrame(D, "fuente string, columna string, tipo_origen string, tipo_silver string, "
                                  "nulable string, rol string, descripcion string, observacion_perfilado string")
display(df_dic)
guardar_control(df_dic, "diccionario_datos")

# COMMAND ----------

# =====================================================================
# PASO 16 - MATRIZ FUENTE - REGLA - DESTINO
# Cada regla: problema identificado, acción a realizar, resultado esperado (exigido por el enunciado).
# Severidad: CORRECCION (se arregla y se acepta) | CUARENTENA (rechazo con reason_code) |
#            DESCARTE_DUP | ADVERTENCIA (se acepta con bandera) | ESQUEMA | TRAZABILIDAD
# =====================================================================
R = [
 ("R00","TODAS","-","No se sabe de qué archivo/lote viene cada fila","Agregar source_file, batch_id, ingest_ts, record_hash","Toda fila trazable hasta el origen","TECNICA","TRAZABILIDAD",None,"bronze.*",None,None),
 ("R01","ordenes","fila completa","Duplicados físicos exactos","Conservar 1ra ocurrencia; las demás a descartes","Sin pedidos repetidos en Silver","TECNICA","DESCARTE_DUP","DUP_EXACT","silver.descartes_duplicados",6,0),
 ("R02","ordenes","order_id","Mismo order_id con contenido distinto en un lote","Enviar todas las versiones a cuarentena","No se elige una versión al azar","NEGOCIO","CUARENTENA","DUP_CONFLICT","silver.cuarentena",0,0),
 ("R03","ordenes","order_date","Fechas dd/MM/yyyy mezcladas con yyyy-MM-dd","Probar yyyy-MM-dd y luego dd/MM/yyyy","Fecha DATE única","SINTACTICA","CORRECCION",None,"silver.ordenes",450,13),
 ("R04","ordenes","order_date","Texto 'fecha_desconocida' o nulo","Rechazar fila","Sin fechas inventadas","SINTACTICA","CUARENTENA","INVALID_DATE","silver.cuarentena",49,1),
 ("R05","ordenes","order_date","Fecha fuera de la ventana 2026-01-01 a 2026-12-02","Rechazar fila","Sin fechas imposibles","NEGOCIO","CUARENTENA","OUT_OF_RANGE_DATE","silver.cuarentena",0,0),
 ("R06","ordenes","unit_price","Coma decimal (89,68)","Reemplazar coma por punto y castear","DECIMAL(18,2)","SINTACTICA","CORRECCION",None,"silver.ordenes",94,2),
 ("R07","ordenes","unit_price","'sin_precio' o nulo","Rechazar (no se imputa del catálogo)","Sin importes inventados","SINTACTICA","CUARENTENA","INVALID_PRICE","silver.cuarentena",44,1),
 ("R08","ordenes","quantity","Cantidad 0 o no numérica","Rechazar fila","Solo cantidades > 0","NEGOCIO","CUARENTENA","INVALID_QTY","silver.cuarentena",56,1),
 ("R09","ordenes","quantity","Cantidad negativa (-2)","Rechazar: las devoluciones solo vienen de devoluciones.csv (evita doble descuento)","Ventas sin negativos","NEGOCIO","CUARENTENA","NEGATIVE_QTY","silver.cuarentena",36,0),
 ("R10","ordenes","status","Mayúsculas y espacios (' delivered ')","trim + upper; validar dominio","PENDING/DELIVERED/CANCELLED","SINTACTICA","CORRECCION",None,"silver.ordenes",1976,35),
 ("R11","ordenes","customer_id","Cliente inexistente (C99999)","Rechazar fila","Integridad referencial","NEGOCIO","CUARENTENA","ORPHAN_CUSTOMER","silver.cuarentena",60,2),
 ("R12","ordenes","product_id","Producto inexistente (P9999)","Rechazar fila","Integridad referencial","NEGOCIO","CUARENTENA","ORPHAN_PRODUCT","silver.cuarentena",39,0),
 ("R13","ordenes_lote_02","esquema","Faltan campos obligatorios (O005101)","Rechazar fila","Sin registros incompletos","TECNICA","CUARENTENA","SCHEMA_MISSING_FIELDS","silver.cuarentena",None,1),
 ("R14","ordenes_lote_02","unknown_field","Campo fuera de contrato (O005102)","Rechazar fila; conservar valor en Bronze","Esquema Silver estable","TECNICA","CUARENTENA","SCHEMA_UNKNOWN_FIELD","silver.cuarentena",None,1),
 ("R15","ordenes_lote_02","promotion_code","Columna nueva no presente en lote 01","Evolución controlada: columna nullable agregada","Sin pérdida silenciosa","TECNICA","ESQUEMA",None,"silver.ordenes",None,51),
 ("R16","ordenes_lote_02","last_updated_at","Varias versiones del mismo pedido","MERGE por order_id; gana mayor fecha_vigencia; igual -> sin cambio; menor -> ignorada","Idempotencia y actualización tardía resuelta","NEGOCIO","CORRECCION",None,"silver.ordenes",None,51),
 ("R17","ordenes_lote_02","status","Transición CANCELLED -> DELIVERED","Aplicar por precedencia y marcar bandera","Transición atípica visible","NEGOCIO","ADVERTENCIA","WARN_STATUS_REVERSAL","silver.ordenes",None,9),
 ("R18","clientes","fila completa","Duplicados exactos (C00003, C00013)","Conservar 1ra ocurrencia","500 clientes únicos","TECNICA","DESCARTE_DUP","DUP_EXACT","silver.descartes_duplicados",2,None),
 ("R19","clientes","contact.email","Email nulo","Aceptar con bandera (no se usa en métricas)","Cliente conservado","NEGOCIO","ADVERTENCIA","WARN_EMAIL_NULL","silver.clientes",18,None),
 ("R20","clientes","address.city","'  CUENCA ' vs 'Cuenca'","trim + initcap","7 ciudades únicas","SINTACTICA","CORRECCION",None,"silver.clientes",16,None),
 ("R21","clientes","contact / address","Estructura anidada","Aplanar a columnas","Tabla plana","TECNICA","CORRECCION",None,"silver.clientes",502,None),
 ("R22","pagos","payment.amount","Monto nulo","Rechazar fila","Sin importes nulos","SINTACTICA","CUARENTENA","NULL_AMOUNT","silver.cuarentena",39,None),
 ("R23","pagos","order_id","Pedido inexistente (O999999)","Rechazar fila","Integridad referencial","NEGOCIO","CUARENTENA","ORPHAN_ORDER","silver.cuarentena",30,None),
 ("R24","pagos","gateway.response","Pago aprobado sobre pedido CANCELLED","Aceptar con bandera (posible reembolso)","Visible en dashboard","NEGOCIO","ADVERTENCIA","WARN_PAID_CANCELLED","silver.pagos",588,None),
 ("R25","pagos","event_time","Pago con fecha anterior al pedido","Aceptar con bandera","Visible en dashboard","NEGOCIO","ADVERTENCIA","WARN_PAY_BEFORE_ORDER","silver.pagos",2097,None),
 ("R26","pagos","payment.amount","Monto aprobado nunca coincide con el importe del pedido","'Pagado' = al menos 1 APPROVED; el recaudo se reporta aparte","Métrica defendible","NEGOCIO","ADVERTENCIA",None,"gold",None,None),
 ("R27","devoluciones","order_id","Pedido inexistente (O999999)","Rechazar fila","Integridad referencial","NEGOCIO","CUARENTENA","ORPHAN_ORDER","silver.cuarentena",3,None),
 ("R28","devoluciones","order_id","Devolución de pedido CANCELLED","Rechazar fila","No se descuenta lo que no se vendió","NEGOCIO","CUARENTENA","RETURN_ON_CANCELLED","silver.cuarentena",56,None),
 ("R29","devoluciones","quantity_returned","Devuelto acumulado > cantidad pedida","Rechazar el evento que excede","Devolución <= venta","NEGOCIO","CUARENTENA","RETURN_QTY_EXCEEDS","silver.cuarentena",27,None),
 ("R30","devoluciones","return_date","Devolución anterior a la fecha del pedido","Aceptar con bandera","Visible en dashboard","NEGOCIO","ADVERTENCIA","WARN_RETURN_BEFORE_ORDER","silver.devoluciones",68,None),
 ("R31","devoluciones","order_id","Devolución sobre pedido PENDING","Aceptar con bandera","Visible en dashboard","NEGOCIO","ADVERTENCIA","WARN_RETURN_ON_PENDING","silver.devoluciones",45,None),
 ("R32","facturas_proveedor","amount_local / issued_at","Separador ';', coma decimal, fecha dd/MM/yyyy","Leer con sep=';', coma->punto, dd/MM/yyyy","DECIMAL y DATE","SINTACTICA","CORRECCION",None,"silver.facturas_proveedor",300,None),
 ("R33","facturas_proveedor","payment_state","PAID / paid","trim + upper","PAID/PENDING/REJECTED","SINTACTICA","CORRECCION",None,"silver.facturas_proveedor",71,None),
 ("R34","facturas_proveedor","order_reference","Factura de proveedor no es venta (0 coincidencias de cliente y monto)","Tabla separada; prohibido sumarla en ventas","Métricas de venta limpias","NEGOCIO","ADVERTENCIA",None,"silver.facturas_proveedor",300,None),
 ("R35","inventario","stock_qty","Stock negativo","Rechazar fila","Sin stock imposible","NEGOCIO","CUARENTENA","NEGATIVE_STOCK","silver.cuarentena",4,None),
 ("R36","inventario","reserved_qty","Reservado > stock","disponible = greatest(stock - reservado, 0) + bandera","Disponibilidad no negativa","NEGOCIO","ADVERTENCIA","WARN_OVER_RESERVED","silver.inventario",22,None),
 ("R37","productos","-","CSV que debe consumirse como Parquet","Generar Parquet una vez y leerlo como fuente","Fuente columnar estable","TECNICA","CORRECCION",None,"bronze.productos",80,None),
]
df_matriz = spark.createDataFrame(R,
    "rule_id string, fuente string, campo string, problema_identificado string, accion_a_realizar string, "
    "resultado_esperado string, tipo_validez string, severidad string, reason_code string, destino string, "
    "filas_lote_01 int, filas_lote_02 int")
display(df_matriz)
guardar_control(df_matriz, "matriz_reglas")

# Prioridad cuando una fila tiene varios problemas: el 1ro es el reason_code principal y todos van en reason_codes
PRIORIDAD_REASON = ["SCHEMA_MISSING_FIELDS", "SCHEMA_UNKNOWN_FIELD", "DUP_CONFLICT", "INVALID_DATE", "OUT_OF_RANGE_DATE",
                    "INVALID_PRICE", "NULL_AMOUNT", "INVALID_QTY", "NEGATIVE_QTY", "NEGATIVE_STOCK",
                    "ORPHAN_CUSTOMER", "ORPHAN_PRODUCT", "ORPHAN_ORDER", "RETURN_ON_CANCELLED", "RETURN_QTY_EXCEEDS"]

# COMMAND ----------

# =====================================================================
# PASO 17 - CONCILIACIÓN ESPERADA (línea base que la Fase C debe reproducir)
# N_origen = N_aceptados + N_rechazados + N_descartados_por_duplicidad   (por fuente y lote)
# =====================================================================
esperado = [
    ("ordenes",            LOTE_01, 5006, 4716, 284, 6),
    ("ordenes",            LOTE_02,  153,  146,   7, 0),
    ("clientes",           LOTE_01,  502,  500,   0, 2),
    ("pagos",              LOTE_01, 4600, 4531,  69, 0),
    ("devoluciones",       LOTE_01,  220,  134,  86, 0),
    ("facturas_proveedor", LOTE_01,  300,  300,   0, 0),
    ("productos",          LOTE_01,   80,   80,   0, 0),
    ("inventario",         LOTE_01,  240,  236,   4, 0),
]
df_conc = (spark.createDataFrame(esperado,
              "fuente string, batch_id string, n_origen int, n_aceptados int, n_rechazados int, n_duplicados int")
           .withColumn("cuadra", F.col("n_origen") == F.col("n_aceptados") + F.col("n_rechazados") + F.col("n_duplicados")))
display(df_conc)
display(df_conc.agg(*[F.sum(c).alias(c) for c in ["n_origen", "n_aceptados", "n_rechazados", "n_duplicados"]]))
# Total esperado: 11101 = 10643 + 450 + 8
# Re-ejecución del LOTE_02: Bronze no vuelve a ingerir (control por batch_id + source_file) y el MERGE da 0 cambios
guardar_control(df_conc, "conciliacion_esperada")

# COMMAND ----------

# =====================================================================
# PASO 18 - GLOSARIO DE MÉTRICAS (borrador para Gold; separa registrado / pagado / entregado / factura)
# =====================================================================
G = [
 ("Pedido registrado", "Pedido válido en silver.ordenes, cualquier estado", "COUNT(order_id)", "silver.ordenes"),
 ("Pedido entregado", "Estado vigente = DELIVERED", "COUNT(order_id) WHERE status='DELIVERED'", "silver.ordenes"),
 ("Pedido cancelado", "Estado vigente = CANCELLED", "COUNT(order_id) WHERE status='CANCELLED'", "silver.ordenes"),
 ("Pedido pagado", "Pedido válido no cancelado con al menos 1 pago APPROVED con monto", "COUNT(DISTINCT order_id)", "silver.ordenes + silver.pagos"),
 ("Venta bruta", "Importe de pedidos DELIVERED", "SUM(quantity * unit_price)", "silver.ordenes"),
 ("Devoluciones valorizadas", "Devoluciones aceptadas de pedidos DELIVERED", "SUM(quantity_returned * unit_price)", "silver.devoluciones + silver.ordenes"),
 ("Venta neta", "Venta bruta menos devoluciones valorizadas", "venta_bruta - devoluciones", "gold"),
 ("Recaudo aprobado", "Suma de pagos APPROVED (no se iguala a venta)", "SUM(amount) WHERE response='APPROVED'", "silver.pagos"),
 ("Tasa de rechazo de pagos", "Intentos DECLINED / intentos totales", "DECLINED / total", "silver.pagos"),
 ("Tasa de rechazo de calidad", "Filas en cuarentena / filas de origen, por fuente y lote", "n_rechazados / n_origen", "control.registro_lotes"),
 ("Monto facturado por proveedor", "Total de facturas de proveedor (nunca se suma a ventas)", "SUM(amount_local)", "silver.facturas_proveedor"),
 ("Stock disponible", "Stock físico menos reservado, mínimo 0", "greatest(stock - reserved, 0)", "silver.inventario"),
]
df_glosario = spark.createDataFrame(G, "metrica string, definicion string, formula string, fuente string")
display(df_glosario)
guardar_control(df_glosario, "glosario_metricas")

# COMMAND ----------

# =====================================================================
# PASO 19 - TABLA DE CONTROL DE LOTES (se llenará desde la Fase B)
# Acción: crear la tabla de registro (solo estructura).
# =====================================================================
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {ESQ_CONTROL}.registro_lotes (
    run_id         STRING    COMMENT 'Identificador único de cada ejecución',
    batch_id       STRING    COMMENT 'LOTE_01 / LOTE_02',
    fuente         STRING,
    source_file    STRING,
    capa           STRING    COMMENT 'BRONZE / SILVER / GOLD',
    n_origen       BIGINT,
    n_aceptados    BIGINT,
    n_rechazados   BIGINT,
    n_duplicados   BIGINT,
    n_insertados   BIGINT    COMMENT 'Efecto del MERGE',
    n_actualizados BIGINT    COMMENT 'Efecto del MERGE',
    estado         STRING    COMMENT 'OK / ERROR / OMITIDO_YA_INGERIDO',
    mensaje        STRING,
    inicio_ts      TIMESTAMP,
    fin_ts         TIMESTAMP
) USING DELTA
COMMENT 'Bitácora de cargas por lote y capa'
""")
print("Tabla creada:", f"{ESQ_CONTROL}.registro_lotes")

# COMMAND ----------

# =====================================================================
# PASO 20 - VERIFICACIÓN DE CIERRE DE LA FASE A
# Resultado esperado: 9 tablas en el esquema control, todas con filas (registro_lotes vacía).
# =====================================================================
tablas = ["inventario_fuentes", "perfilado_columnas", "integridad_referencial", "contrato_fuentes",
          "diccionario_datos", "matriz_reglas", "conciliacion_esperada", "glosario_metricas", "registro_lotes"]
display(spark.createDataFrame([(t, spark.table(f"{ESQ_CONTROL}.{t}").count()) for t in tablas],
                              "tabla string, filas long"))

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## Arquitectura Medallion – Retail Andino 360
# MAGIC
# MAGIC     FUENTES  (/Volumes/workspace/bronze/taller_retail)
# MAGIC       entrada_csv/*.csv · entrada_json/*.jsonl · entrada_parquet/*.parquet · incremental/*.jsonl
# MAGIC                      │  lectura sin inferir tipos + source_file, batch_id, ingest_ts, record_hash
# MAGIC                      ▼
# MAGIC     BRONZE  (solo append, nunca overwrite)
# MAGIC       ordenes · ordenes_cambios · clientes · pagos · devoluciones · facturas_proveedor · productos · inventario
# MAGIC                      │  normalizar → validar → separar
# MAGIC                      ▼
# MAGIC     SILVER
# MAGIC       ordenes (MERGE por order_id, gana mayor fecha_vigencia) · clientes · pagos · devoluciones
# MAGIC       facturas_proveedor (aislada de ventas) · productos · inventario
# MAGIC       cuarentena (reason_code + registro original) · descartes_duplicados
# MAGIC                      │  hechos y dimensiones
# MAGIC                      ▼
# MAGIC     GOLD
# MAGIC       dim_cliente · dim_producto · dim_ciudad · dim_fecha
# MAGIC       fact_ventas (1 fila = pedido) · fact_pagos (1 fila = intento) · fact_devoluciones (1 fila = devolución)
# MAGIC       fact_inventario (producto × bodega × fecha) · kpi_* → Dashboard
# MAGIC
# MAGIC     CONTROL: inventario_fuentes · perfilado · contratos · diccionario · matriz_reglas · conciliacion_esperada · registro_lotes
# MAGIC     ORQUESTACIÓN (Fase F): Job  Bronze → Silver → Gold → Validaciones