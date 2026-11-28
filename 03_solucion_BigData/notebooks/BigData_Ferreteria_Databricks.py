# Databricks notebook source
# MAGIC %md
# MAGIC # Solución Big Data – Multiconstrucciones Río Santa S.A.C.
# MAGIC Arquitectura Medallion (Bronze → Silver → Gold) con Apache Spark (PySpark) en Databricks.
# MAGIC
# MAGIC **Pasos previos:** ejecutar la celda 1, subir los seis CSV a `/Volumes/workspace/bronze/raw_ferreteria/`
# MAGIC (Catalog → workspace → bronze → raw_ferreteria → Upload to this volume) y luego ejecutar todo el notebook.
# MAGIC El parámetro `factor` permite procesar los escenarios N1 (1×), N2 (10×) y N3 (100×).

# COMMAND ----------

# 1. Configuración del entorno
from pyspark.sql import functions as F
from pyspark.sql import Window
import time, uuid

CATALOG = "workspace"
for esquema in ["bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{esquema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.raw_ferreteria")

RAW = f"/Volumes/{CATALOG}/bronze/raw_ferreteria"
dbutils.widgets.dropdown("factor", "1", ["1", "10", "100"], "Factor de volumen")
FACTOR = int(dbutils.widgets.get("factor"))
SUFIJO = "" if FACTOR == 1 else f"_x{FACTOR}"
ID_EJECUCION = str(uuid.uuid4())[:8]
LOG = []

def registrar(etapa, inicio, filas):
    LOG.append((ID_EJECUCION, FACTOR, etapa, round(time.time() - inicio, 3), int(filas)))

def guardar(df, capa, tabla):
    nombre = f"{CATALOG}.{capa}.{tabla}{SUFIJO if capa != 'bronze' else ''}"
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(nombre)
    return spark.table(nombre)

print("Factor:", FACTOR, "| Ejecución:", ID_EJECUCION)

# COMMAND ----------

# MAGIC %md ## 2. Capa Bronze: ingesta de los CSV en DataFrames de Spark

# COMMAND ----------

ARCHIVOS = ["Ventas", "Detalle_Venta", "Compras", "Detalle_Compra", "Productos", "Categorias"]

def leer_csv(nombre):
    df = (spark.read
          .option("header", True)
          .option("sep", ";")
          .option("encoding", "UTF-8")
          .option("quote", '"')
          .option("escape", '"')
          .option("inferSchema", False)
          .csv(f"{RAW}/{nombre}.csv"))
    # Elimina el BOM y espacios de los nombres de columna
    df = df.toDF(*[c.replace("﻿", "").strip() for c in df.columns])
    return (df.withColumn("_archivo_origen", F.col("_metadata.file_name"))
              .withColumn("_fecha_ingesta", F.current_timestamp()))

bronze = {}
for nombre in ARCHIVOS:
    t0 = time.time()
    bronze[nombre] = guardar(leer_csv(nombre), "bronze", nombre.lower())
    registrar(f"bronze_{nombre.lower()}", t0, bronze[nombre].count())

display(spark.createDataFrame([(n, bronze[n].count(), len(bronze[n].columns) - 2) for n in ARCHIVOS],
                              ["Tabla", "Filas", "Columnas"]))

# COMMAND ----------

# MAGIC %md ## 3. Escalamiento controlado del volumen (N1, N2, N3)

# COMMAND ----------

OFFSET = 1_000_000

def escalar(df, ids):
    """Replica las filas FACTOR veces conservando las relaciones cabecera-detalle."""
    if FACTOR == 1:
        return df
    rep = spark.range(FACTOR).withColumnRenamed("id", "_k")
    out = df.crossJoin(rep)
    for c in ids:
        out = out.withColumn(c, (F.col(c).cast("long") + F.col("_k") * F.lit(OFFSET)).cast("string"))
    return out.drop("_k")

src = {
    "Ventas": escalar(bronze["Ventas"], ["ID_Venta"]),
    "Detalle_Venta": escalar(bronze["Detalle_Venta"], ["ID_Detalle", "ID_Venta"]),
    "Compras": escalar(bronze["Compras"], ["ID_Compra"]),
    "Detalle_Compra": escalar(bronze["Detalle_Compra"], ["ID_Detalle", "ID_Compra"]),
    "Productos": bronze["Productos"],
    "Categorias": bronze["Categorias"],
}

# COMMAND ----------

# MAGIC %md ## 4. Análisis exploratorio de datos (EDA)

# COMMAND ----------

# 4.1 Esquemas y conteos
for n in ARCHIVOS:
    print(n, src[n].count())
    src[n].printSchema()

# COMMAND ----------

# 4.2 Valores nulos o vacíos por columna
def nulos(df, nombre):
    cols = [c for c in df.columns if not c.startswith("_")]
    return df.select(F.lit(nombre).alias("Tabla"),
                     *[F.sum((F.col(c).isNull() | (F.trim(F.col(c)) == "")).cast("int")).alias(c) for c in cols])

for n in ARCHIVOS:
    display(nulos(src[n], n))

# COMMAND ----------

# 4.3 Duplicados por clave
claves = {"Ventas": ["ID_Venta"], "Detalle_Venta": ["ID_Detalle"], "Compras": ["ID_Compra"],
          "Detalle_Compra": ["ID_Detalle"], "Productos": ["ID_Producto"], "Categorias": ["ID_Categoria"]}
display(spark.createDataFrame(
    [(n, src[n].count() - src[n].dropDuplicates(claves[n]).count()) for n in ARCHIVOS],
    ["Tabla", "Duplicados_por_clave"]))

# COMMAND ----------

# 4.4 Estadísticas descriptivas
display(src["Ventas"].select(F.col("Total").cast("double").alias("Total_Venta")).describe())
display(src["Detalle_Venta"].select(F.col("Cantidad").cast("int").alias("Cantidad"),
                                     F.col("Precio_Unitario").cast("double").alias("Precio_Unitario"),
                                     F.col("Subtotal").cast("double").alias("Subtotal")).describe())
display(src["Productos"].select(F.col("Precio_Unitario").cast("double").alias("Precio"),
                                 F.col("Stock").cast("int").alias("Stock")).describe())

# COMMAND ----------

# 4.5 Distribución de ventas por estado y por mes
display(src["Ventas"].groupBy("Estado")
        .agg(F.count("*").alias("Operaciones"), F.round(F.sum(F.col("Total").cast("double")), 2).alias("Importe"))
        .orderBy(F.desc("Importe")))
display(src["Ventas"].groupBy(F.substring("Fecha_Venta", 1, 7).alias("Periodo"))
        .agg(F.count("*").alias("Operaciones")).orderBy("Periodo"))

# COMMAND ----------

# 4.6 Calidad de textos del catálogo de productos
p = src["Productos"]
print("Nombres con espacios sobrantes:", p.filter(F.col("Nombre_Producto") != F.trim("Nombre_Producto")).count())
nom = p.groupBy(F.upper(F.trim("Nombre_Producto")).alias("Nombre")).count().filter("count > 1")
print("Nombres repetidos con distinto ID:", nom.count())
display(nom.orderBy(F.desc("count")))
display(p.groupBy("ID_Categoria").count().join(src["Categorias"], "ID_Categoria", "right")
        .select("ID_Categoria", "Nombre_Categoria", F.coalesce("count", F.lit(0)).alias("Productos")))

# COMMAND ----------

# MAGIC %md ## 5. Capa Silver: limpieza, validación y transformación

# COMMAND ----------

t0 = time.time()

# 5.1 Categorías
cat = (src["Categorias"]
       .select(F.col("ID_Categoria").cast("int").alias("ID_Categoria"),
               F.trim("Nombre_Categoria").alias("Nombre_Categoria"))
       .na.drop(subset=["ID_Categoria"])
       .dropDuplicates(["ID_Categoria"]))

# 5.2 Productos
w_nom = Window.partitionBy("Nombre_Producto")
prod = (src["Productos"]
        .withColumnRenamed("Precio_Unitario", "Precio_Lista")
        .select(F.col("ID_Producto").cast("int").alias("ID_Producto"),
                F.upper(F.regexp_replace(F.trim("Nombre_Producto"), r"\s+", " ")).alias("Nombre_Producto"),
                F.col("ID_Categoria").cast("int").alias("ID_Categoria"),
                F.col("Precio_Lista").cast("decimal(10,2)").alias("Precio_Lista"),
                F.col("Stock").cast("int").alias("Stock"))
        .na.drop(subset=["ID_Producto"])
        .na.fill({"Stock": 0})
        .dropDuplicates(["ID_Producto"])
        .join(cat, "ID_Categoria", "left")
        .na.fill({"Nombre_Categoria": "Sin categoría"})
        .withColumn("Nombre_Repetido", F.count("*").over(w_nom) > 1))

# 5.3 Ventas (cabecera)
ventas = (src["Ventas"]
          .select(F.col("ID_Venta").cast("long").alias("ID_Venta"),
                  F.to_date("Fecha_Venta", "yyyy-MM-dd").alias("Fecha_Venta"),
                  F.col("Total").cast("decimal(12,2)").alias("Total"),
                  F.initcap(F.trim("Estado")).alias("Estado"))
          .dropDuplicates(["ID_Venta"])
          .withColumn("Motivo", F.when(F.col("ID_Venta").isNull(), "ID nulo")
                                 .when(F.col("Fecha_Venta").isNull(), "Fecha inválida")
                                 .when(~F.col("Fecha_Venta").between("2025-10-01", "2026-09-30"), "Fuera de periodo")
                                 .when(~F.col("Estado").isin("Pagado", "Pendiente", "Anulado"), "Estado inválido")
                                 .when(F.col("Total").isNull() | (F.col("Total") <= 0), "Importe inválido")))

# 5.4 Detalle de venta
ids_v = ventas.filter("Motivo IS NULL").select("ID_Venta").withColumn("_v", F.lit(1))
ids_p = prod.select("ID_Producto").withColumn("_p", F.lit(1))
det_v = (src["Detalle_Venta"]
         .select(F.col("ID_Detalle").cast("long").alias("ID_Detalle"),
                 F.col("ID_Venta").cast("long").alias("ID_Venta"),
                 F.col("ID_Producto").cast("int").alias("ID_Producto"),
                 F.col("Cantidad").cast("int").alias("Cantidad"),
                 F.col("Precio_Unitario").cast("decimal(10,2)").alias("Precio_Unitario"),
                 F.col("Subtotal").cast("decimal(12,2)").alias("Subtotal"))
         .dropDuplicates(["ID_Detalle"])
         .join(ids_v, "ID_Venta", "left").join(ids_p, "ID_Producto", "left")
         .withColumn("Motivo", F.when(F.col("_v").isNull(), "Venta inexistente o rechazada")
                                .when(F.col("_p").isNull(), "Producto inexistente")
                                .when(F.col("Cantidad").isNull() | (F.col("Cantidad") <= 0), "Cantidad inválida")
                                .when(F.col("Precio_Unitario").isNull() | (F.col("Precio_Unitario") <= 0), "Precio inválido")
                                .when(F.abs(F.round(F.col("Cantidad") * F.col("Precio_Unitario"), 2) - F.col("Subtotal")) > 0.01,
                                      "Subtotal no coincide"))
         .drop("_v", "_p"))

# 5.5 Conciliación cabecera-detalle de ventas
dif_v = (det_v.filter("Motivo IS NULL").groupBy("ID_Venta").agg(F.sum("Subtotal").alias("Suma_Detalle"))
         .join(ventas.filter("Motivo IS NULL"), "ID_Venta", "right")
         .filter(F.coalesce("Suma_Detalle", F.lit(0)) != F.col("Total"))
         .select("ID_Venta"))
ventas = (ventas.join(dif_v.withColumn("_d", F.lit(1)), "ID_Venta", "left")
          .withColumn("Motivo", F.when(F.col("Motivo").isNull() & F.col("_d").isNotNull(),
                                       "Total distinto a la suma del detalle").otherwise(F.col("Motivo")))
          .drop("_d"))

# 5.6 Compras y detalle de compra
compras = (src["Compras"]
           .select(F.col("ID_Compra").cast("long").alias("ID_Compra"),
                   F.to_date("Fecha_Compra", "yyyy-MM-dd").alias("Fecha_Compra"),
                   F.col("Total").cast("decimal(12,2)").alias("Total"))
           .dropDuplicates(["ID_Compra"])
           .withColumn("Motivo", F.when(F.col("ID_Compra").isNull(), "ID nulo")
                                  .when(F.col("Fecha_Compra").isNull(), "Fecha inválida")
                                  .when(~F.col("Fecha_Compra").between("2025-10-01", "2026-09-30"), "Fuera de periodo")
                                  .when(F.col("Total").isNull() | (F.col("Total") <= 0), "Importe inválido")))
ids_c = compras.filter("Motivo IS NULL").select("ID_Compra").withColumn("_c", F.lit(1))
det_c = (src["Detalle_Compra"]
         .select(F.col("ID_Detalle").cast("long").alias("ID_Detalle"),
                 F.col("ID_Compra").cast("long").alias("ID_Compra"),
                 F.col("ID_Producto").cast("int").alias("ID_Producto"),
                 F.col("Cantidad").cast("int").alias("Cantidad"),
                 F.col("Subtotal").cast("decimal(12,2)").alias("Subtotal"))
         .dropDuplicates(["ID_Detalle"])
         .join(ids_c, "ID_Compra", "left").join(ids_p, "ID_Producto", "left")
         .withColumn("Motivo", F.when(F.col("_c").isNull(), "Compra inexistente o rechazada")
                                .when(F.col("_p").isNull(), "Producto inexistente")
                                .when(F.col("Cantidad").isNull() | (F.col("Cantidad") <= 0), "Cantidad inválida")
                                .when(F.col("Subtotal").isNull() | (F.col("Subtotal") <= 0), "Importe inválido"))
         .drop("_c", "_p"))

# 5.7 Registro de rechazos
def rech(df, entidad, id_col):
    return df.filter("Motivo IS NOT NULL").select(F.lit(entidad).alias("Entidad"),
                                                  F.col(id_col).cast("string").alias("ID_Registro"), "Motivo")
rechazos = (rech(ventas, "Ventas", "ID_Venta").unionByName(rech(det_v, "Detalle_Venta", "ID_Detalle"))
            .unionByName(rech(compras, "Compras", "ID_Compra")).unionByName(rech(det_c, "Detalle_Compra", "ID_Detalle"))
            .withColumn("ID_Ejecucion", F.lit(ID_EJECUCION)))

# 5.8 Datos válidos enriquecidos y persistencia Silver
per = lambda c: [F.year(c).alias("Anio"), F.month(c).alias("Mes"), F.date_format(c, "yyyy-MM").alias("Periodo")]
s_ventas = guardar(ventas.filter("Motivo IS NULL").drop("Motivo").select("*", *per("Fecha_Venta")), "silver", "ventas")
s_det_v = guardar(det_v.filter("Motivo IS NULL").drop("Motivo"), "silver", "detalle_venta")
s_compras = guardar(compras.filter("Motivo IS NULL").drop("Motivo").select("*", *per("Fecha_Compra")), "silver", "compras")
s_det_c = guardar(det_c.filter("Motivo IS NULL").drop("Motivo"), "silver", "detalle_compra")
s_prod = guardar(prod, "silver", "productos")
s_cat = guardar(cat, "silver", "categorias")
s_rech = guardar(rechazos, "silver", "rechazos")
s_vd = guardar(s_det_v.join(s_ventas, "ID_Venta").join(s_prod.select("ID_Producto", "Nombre_Producto", "Nombre_Categoria"),
                                                    "ID_Producto"), "silver", "ventas_detalle")
registrar("silver", t0, s_det_v.count() + s_det_c.count())

display(s_rech.groupBy("Entidad", "Motivo").count())

# COMMAND ----------

# MAGIC %md ## 6. Capa Gold: indicadores de negocio

# COMMAND ----------

t0 = time.time()

ing = s_ventas.filter(F.col("Estado") == "Pagado").groupBy("Periodo").agg(F.sum("Total").alias("Ingresos_Referenciales"))
egr = s_compras.groupBy("Periodo").agg(F.sum("Total").alias("Egresos_Referenciales"))
w_acum = Window.orderBy("Periodo").rowsBetween(Window.unboundedPreceding, 0)
g_kpi = guardar(ing.join(egr, "Periodo", "full").na.fill(0)
                .withColumn("Balance_Mensual", F.col("Ingresos_Referenciales") - F.col("Egresos_Referenciales"))
                .withColumn("Deficit_Mensual", F.greatest(F.lit(0), F.col("Egresos_Referenciales") - F.col("Ingresos_Referenciales")))
                .withColumn("Saldo_Acumulado", F.sum("Balance_Mensual").over(w_acum))
                .orderBy("Periodo"), "gold", "kpi_financiero_mensual")

tot = s_ventas.agg(F.sum("Total")).first()[0]
g_estado = guardar(s_ventas.groupBy("Estado")
                   .agg(F.count("*").alias("Operaciones"), F.sum("Total").alias("Importe"))
                   .withColumn("Porcentaje", F.round(F.col("Importe") / F.lit(tot) * 100, 2)), "gold", "ventas_estado")

validas = s_vd.filter(F.col("Estado") != "Anulado")
g_cat = guardar(validas.groupBy("Nombre_Categoria").agg(F.sum("Subtotal").alias("Ventas_Validas"),
                                                        F.sum("Cantidad").alias("Unidades"))
                .orderBy(F.desc("Ventas_Validas")), "gold", "ventas_categoria")
g_top = guardar(validas.groupBy("Nombre_Producto").agg(F.sum("Cantidad").alias("Unidades_Vendidas"))
                .orderBy(F.desc("Unidades_Vendidas")).limit(10), "gold", "top_productos")
g_stock = guardar(s_prod.groupBy("Nombre_Categoria").agg(F.sum("Stock").alias("Stock_Disponible"),
                                                         F.count("*").alias("Productos"))
                  .orderBy(F.desc("Stock_Disponible")), "gold", "stock_categoria")

k = g_kpi.agg(F.sum("Ingresos_Referenciales").alias("i"), F.sum("Egresos_Referenciales").alias("e"),
              F.sum("Deficit_Mensual").alias("d")).first()
est = {r["Estado"]: r for r in g_estado.collect()}
g_resumen = guardar(spark.createDataFrame([(
    float(k["i"]), float(k["e"]), float(k["i"] - k["e"]), float(k["d"]),
    float(est["Pendiente"]["Importe"]), float(est["Anulado"]["Importe"]),
    float(est["Pagado"]["Importe"] + est["Pendiente"]["Importe"]),
    int(est["Pagado"]["Operaciones"] + est["Pendiente"]["Operaciones"]),
    int(validas.agg(F.sum("Cantidad")).first()[0]), int(s_prod.agg(F.sum("Stock")).first()[0]))],
    ["Ingresos", "Egresos", "Balance", "Deficit_Total", "Ventas_Pendientes", "Ventas_Anuladas",
     "Ventas_Validas", "Num_Ventas_Validas", "Unidades_Vendidas", "Stock_Disponible"]), "gold", "kpi_resumen")
registrar("gold", t0, g_kpi.count())
display(g_kpi)
display(g_resumen)

# COMMAND ----------

# MAGIC %md ## 7. Conciliación origen → Silver → Gold

# COMMAND ----------

num = lambda df, c: float(df.agg(F.sum(F.col(c).cast("decimal(14,2)"))).first()[0] or 0)
filas = [
    ("Detalles de venta", float(src["Detalle_Venta"].count()), float(s_det_v.count())),
    ("Importe de ventas", num(src["Ventas"], "Total"), num(s_ventas, "Total")),
    ("Detalles de compra", float(src["Detalle_Compra"].count()), float(s_det_c.count())),
    ("Importe de compras", num(src["Compras"], "Total"), num(s_compras, "Total")),
    ("Ingresos referenciales", num(src["Ventas"].filter(F.trim("Estado") == "Pagado"), "Total"), float(k["i"])),
    ("Egresos referenciales", num(src["Compras"], "Total"), float(k["e"])),
]
g_conc = guardar(spark.createDataFrame(filas, ["Indicador", "Origen", "Procesado"])
                 .withColumn("Diferencia", F.round(F.col("Origen") - F.col("Procesado"), 2))
                 .withColumn("ID_Ejecucion", F.lit(ID_EJECUCION)), "gold", "conciliacion")
display(g_conc)
assert g_conc.filter("Diferencia <> 0").count() == 0, "La conciliación falló: revisar silver.rechazos"

# COMMAND ----------

# MAGIC %md ## 8. Registro de la ejecución

# COMMAND ----------

(spark.createDataFrame(LOG, ["ID_Ejecucion", "Factor", "Etapa", "Duracion_s", "Filas"])
 .withColumn("Filas_por_s", F.round(F.col("Filas") / F.col("Duracion_s"), 2))
 .withColumn("Fecha_Ejecucion", F.current_timestamp())
 .write.mode("append").saveAsTable(f"{CATALOG}.gold.log_ejecuciones"))
display(spark.table(f"{CATALOG}.gold.log_ejecuciones").orderBy(F.desc("Fecha_Ejecucion")))
