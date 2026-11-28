# Solución Big Data – Databricks

## Contenido

| Carpeta | Contenido |
|---|---|
| `datasets/` | 6 archivos CSV exportados desde SQL Server (27,018 registros, sin datos personales) |
| `notebooks/` | Notebook PySpark en formato fuente de Databricks |
| `arquitectura/` | Diagrama de la arquitectura |

## Etapas del notebook

| Celda | Etapa | Resultado |
|---|---|---|
| 1 | Configuración | Esquemas `bronze`, `silver`, `gold`, volumen `raw_ferreteria` y parámetro `factor` |
| 2 | Bronze | Lectura de los CSV con `spark.read.csv` y tablas Delta con `_archivo_origen` y `_fecha_ingesta` |
| 3 | Escalamiento | Réplica controlada de cabeceras y detalles: N1 (1×), N2 (10×), N3 (100×) |
| 4 | EDA | `count`, `printSchema`, nulos, duplicados, `describe`, `groupBy` |
| 5 | Silver | `select`, `cast`, `filter`, `trim`, `initcap`, `na.drop`, `na.fill`, `dropDuplicates`, `withColumnRenamed`, `join` y tabla de rechazos |
| 6 | Gold | KPI financieros, ventas por estado, categoría, top de productos, stock y resumen |
| 7 | Conciliación | Comparación origen vs. procesado; se detiene si hay diferencias |
| 8 | Registro | `gold.log_ejecuciones` con duración y filas por segundo por etapa |

## Ejecución

1. **Workspace → Import** → subir `notebooks/BigData_Ferreteria_Databricks.py`.
2. Conectar a **Serverless** y ejecutar solo la celda 1.
3. Subir los 6 CSV a `/Volumes/workspace/bronze/raw_ferreteria/`.
4. Con **Factor de volumen = 1**, pulsar **Run all**.
5. Repetir **Run all** con factor 10 y 100.

> Cambiar el factor vuelve a ejecutar la celda 1 y reinicia el registro; por eso siempre se usa **Run all** y no el botón de una celda suelta.
