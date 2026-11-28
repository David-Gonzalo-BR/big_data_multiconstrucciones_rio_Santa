# Solución de Business Intelligence y Big Data – Multiconstrucciones Río Santa S.A.C.

Proyecto final del curso **Base de Datos Avanzadas y Big Data (NRC 26055)** – Universidad Privada del Norte, periodo 2026-2.

Implementación de una solución **BI** (SQL Server, Data Mart, ETL y Power BI) y una solución **Big Data** (Databricks, Apache Spark, PySpark y Delta Lake) para la ferretería Multiconstrucciones Río Santa S.A.C., Huaral.

---

## 1. Problemática

La empresa registra sus ventas, compras y productos en una base transaccional, pero no cuenta con información consolidada para conocer sus **ingresos, egresos y balances mensuales referenciales**, ni para identificar los meses en los que podría necesitar **financiamiento**.

**Objetivo:** construir dos soluciones que generen los mismos indicadores financieros y comerciales, comprobar su exactitud y evaluar su comportamiento ante volúmenes crecientes de datos.

## 2. Equipo

| Integrante | Responsabilidad |
|---|---|
| Gabriel Tuesta Angel Fabian | Base de datos y ETL |
| Bonifacio Rosales David Gonzalo | Business Intelligence |
| Príncipe Altamirano Oscar Sebastian | Calidad de datos |
| Portugal Goycochea Esperanza Jasmine | Experimentación y documentación |
| Mas Checan Segundo Manuel | Big Data |

**Docente:** Chavez Bardales Victor Isaac

## 3. Tecnologías

| Solución | Herramientas |
|---|---|
| BI | SQL Server 2022, SSMS, T-SQL, Power BI Desktop |
| Big Data | Databricks (Free Edition, cómputo serverless), Apache Spark, PySpark, Spark SQL, Delta Lake, Unity Catalog, Genie |
| Versionamiento | Git y GitHub |

## 4. Estructura del repositorio

```
big_data_multiconstrucciones_rio_Santa/
├── 01_base_datos_origen/
│   └── Ferreteria_BD_anonimizada.sql        Base transaccional Ferreteria (9 tablas, datos personales anonimizados)
├── 02_solucion_BI/
│   ├── sql/
│   │   ├── 01_Ferreteria_DataMart_DDL.sql   Data Mart: esquema dm, 5 dimensiones y Fact_Ventas
│   │   └── 02_ETL_Ferreteria_DataMart.sql   Proceso ETL con transacción, TRY/CATCH y reconciliación
│   └── powerbi/                             Dashboard de Power BI (.pbix)
├── 03_solucion_BigData/
│   ├── datasets/                            6 CSV desidentificados (27,018 registros)
│   ├── notebooks/
│   │   └── BigData_Ferreteria_Databricks.py Notebook PySpark: Bronze → Silver → Gold, EDA, conciliación y escenarios N1/N2/N3
│   └── arquitectura/                        Diagrama de la arquitectura Big Data
├── 04_experimentacion/                      Matriz de experimentos y carpeta por integrante
├── 05_evidencias/
│   ├── bi/                                  Evidencias de la solución BI
│   └── big_data/                            Evidencias de la solución Big Data (E-BD-01 a E-BD-16)
├── 06_informe/                              Informe técnico final
└── docs/                                    Diccionario de datos e indicadores
```

## 5. Datos

| Archivo | Filas | Contenido |
|---|---:|---|
| Ventas.csv | 5,959 | ID_Venta, Fecha_Venta, Total, Estado |
| Detalle_Venta.csv | 18,111 | ID_Detalle, ID_Venta, ID_Producto, Cantidad, Precio_Unitario, Subtotal |
| Compras.csv | 264 | ID_Compra, Fecha_Compra, Total |
| Detalle_Compra.csv | 722 | ID_Detalle, ID_Compra, ID_Producto, Cantidad, Subtotal |
| Productos.csv | 1,948 | ID_Producto, Nombre_Producto, ID_Categoria, Precio_Unitario, Stock |
| Categorias.csv | 14 | ID_Categoria, Nombre_Categoria |
| **Total** | **27,018** | Periodo octubre 2025 – septiembre 2026 · separador `;` · UTF-8 |

**Privacidad:** los CSV no contienen datos de clientes, empleados ni proveedores. En el script de la base de origen, los nombres, documentos, direcciones y teléfonos de clientes y empleados fueron reemplazados por valores ficticios que conservan las relaciones entre tablas.

## 6. Arquitectura Big Data

![Arquitectura Big Data](03_solucion_BigData/arquitectura/arquitectura_bigdata.png)

| Capa | Tablas | Función |
|---|---|---|
| Bronze | ventas, detalle_venta, compras, detalle_compra, productos, categorias | Copia fiel de los CSV con metadatos de ingesta |
| Silver | ventas, detalle_venta, compras, detalle_compra, productos, categorias, ventas_detalle, rechazos | Limpieza, validación, integración y registro de rechazos |
| Gold | kpi_financiero_mensual, ventas_estado, ventas_categoria, top_productos, stock_categoria, kpi_resumen, conciliacion, log_ejecuciones | Indicadores, conciliación y rendimiento |

## 7. Cómo reproducir el proyecto

### 7.1 Solución BI (SQL Server y Power BI)

1. Instalar SQL Server 2022 y SQL Server Management Studio.
2. Ejecutar `01_base_datos_origen/Ferreteria_BD_anonimizada.sql` para crear la base **Ferreteria**.
3. Ejecutar `02_solucion_BI/sql/01_Ferreteria_DataMart_DDL.sql` para crear el Data Mart (se ejecuta una sola vez).
4. Ejecutar `02_solucion_BI/sql/02_ETL_Ferreteria_DataMart.sql` para cargar dimensiones y hechos.
5. Verificar: **18,111** filas en `dm.Fact_Ventas` y diferencia **S/ 0.00** frente a `dbo.Detalle_Venta`.
6. Abrir el archivo `.pbix` de `02_solucion_BI/powerbi/` en Power BI Desktop, cambiar el origen al servidor local y pulsar **Actualizar**.

### 7.2 Solución Big Data (Databricks)

1. En Databricks: **Workspace → Import** → subir `03_solucion_BigData/notebooks/BigData_Ferreteria_Databricks.py`.
2. Conectar el notebook a **Serverless** y ejecutar solo la **celda 1** (crea los esquemas `bronze`, `silver`, `gold` y el volumen `raw_ferreteria`).
3. **Catalog → workspace → bronze → raw_ferreteria → Upload to this volume** → subir los 6 CSV de `03_solucion_BigData/datasets/`.
4. En **Parameters**, dejar **Factor de volumen = 1** y pulsar **Run all**.
5. Verificar en la celda 7 que la columna **Diferencia** sea **0** en todos los indicadores.
6. Repetir **Run all** con factor **10** (N2) y **100** (N3). No usar el botón ▶ de una celda suelta.
7. Crear el dashboard (**Dashboards → Create dashboard**) y el espacio **Genie** sobre las tablas de `workspace.gold`.

## 8. Resultados principales (escenario N1)

| Indicador | Valor |
|---|---:|
| Ingresos referenciales (ventas pagadas) | S/ 1,466,195.89 |
| Egresos referenciales (compras) | S/ 914,241.29 |
| Balance referencial | S/ 551,954.60 |
| Déficit referencial (octubre 2025) | S/ 181,520.97 |
| Ventas válidas (pagadas + pendientes) | S/ 1,570,875.08 en 5,760 operaciones |
| Ventas pendientes | S/ 104,679.19 |
| Ventas anuladas | S/ 53,814.19 |
| Unidades vendidas | 70,756 |
| Stock disponible | 166,182 |

- **Octubre de 2025** es el único mes con déficit: concentró S/ 308,951.73 en compras (33.8 % del periodo).
- El saldo acumulado se vuelve positivo en **diciembre de 2025** y cierra en **S/ 551,954.60**.
- Los indicadores de Databricks coinciden con SQL Server y Power BI (**diferencia S/ 0.00**).

### Escalabilidad Big Data (etapa Silver)

| Escenario | Factor | Filas de detalle | Duración (s) | Filas por segundo |
|---|---:|---:|---:|---:|
| N1 | 1× | 18,833 | 38.27 | 492.07 |
| N2 | 10× | 188,330 | 38.02 | 4,953.18 |
| N3 | 100× | 1,883,300 | 31.17 | 60,424.15 |

El volumen creció 100 veces sin aumentar el tiempo de la etapa Silver.

## 9. Experimentación

Cada integrante realiza un experimento BI y uno Big Data. El detalle está en [`04_experimentacion/`](04_experimentacion/README.md).

## 10. Evidencias

El índice de evidencias está en [`05_evidencias/`](05_evidencias/README.md).

## 11. Uso responsable de inteligencia artificial

| Herramienta | Uso | Verificación |
|---|---|---|
| ChatGPT (OpenAI) | Organización y redacción de secciones del informe; explicación de conceptos | Revisión del equipo |
| Claude (Anthropic) | Apoyo en scripts SQL, notebook PySpark y redacción técnica | Ejecución y conciliación de resultados |
| Genie (Databricks) | Consultas en lenguaje natural sobre las tablas Gold | Comparación con `gold.conciliacion` |

---

**Universidad Privada del Norte** · Facultad de Ingeniería · Ingeniería de Sistemas Computacionales · Huaral, 2026
