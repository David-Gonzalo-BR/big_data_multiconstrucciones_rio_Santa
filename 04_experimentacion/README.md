# Experimentación

Cada integrante realiza como mínimo un experimento sobre la solución BI y uno sobre la solución Big Data. Cada ficha documenta objetivo, procedimiento, configuración de prueba, resultados, comparación y evidencias.

## Pregunta experimental

¿En qué medida las soluciones BI y Big Data permiten obtener indicadores financieros y comerciales consistentes, mejorar el acceso a la información y procesar volúmenes crecientes de datos para apoyar la evaluación de posibles necesidades de financiamiento?

## Hipótesis

| Código | Hipótesis |
|---|---|
| H1 | Los indicadores financieros y comerciales de ambas soluciones coinciden con los valores de referencia del origen |
| H2 | La solución BI obtiene tiempos de respuesta inferiores a cinco segundos en el escenario N1 |
| H3 | La transformación en Databricks procesa el escenario N1 en menos de 60 segundos, sin considerar el inicio del entorno |
| H4 | Ambas soluciones procesan los escenarios N1, N2 y N3 manteniendo la consistencia de los resultados |
| H5 | La ejecución repetida de los procesos de carga no genera duplicados ni diferencias monetarias |
| H6 | Las reglas de calidad y los mecanismos de recuperación detectan inconsistencias y recuperan un estado válido |

## Escenarios de volumen

| Escenario | Factor | Detalles de venta | Detalles de compra | Detalles totales Big Data |
|---|---:|---:|---:|---:|
| N1 | 1× | 18,111 | 722 | 18,833 |
| N2 | 10× | 181,110 | 7,220 | 188,330 |
| N3 | 100× | 1,811,100 | 72,200 | 1,883,300 |

## Matriz de experimentos

| Integrante | Solución | Código | Experimento | Ficha | Estado |
|---|---|---|---|---|---|
| Gabriel Tuesta Angel Fabian | Business Intelligence | EXP-BI-01 | Idempotencia del proceso ETL | [01_Gabriel_Tuesta/BI](01_Gabriel_Tuesta/BI/README.md) | Pendiente |
| Gabriel Tuesta Angel Fabian | Big Data | EXP-BD-01 | Recuperación de tablas Delta | [01_Gabriel_Tuesta/BigData](01_Gabriel_Tuesta/BigData/README.md) | Pendiente |
| Bonifacio Rosales David Gonzalo | Business Intelligence | EXP-BI-02 | Exactitud y rendimiento de indicadores en Power BI | [02_David_Bonifacio/BI](02_David_Bonifacio/BI/README.md) | Pendiente |
| Bonifacio Rosales David Gonzalo | Big Data | EXP-BD-02 | Conciliación de indicadores en Databricks | [02_David_Bonifacio/BigData](02_David_Bonifacio/BigData/README.md) | Pendiente |
| Príncipe Altamirano Oscar Sebastian | Business Intelligence | EXP-BI-03 | Validación de calidad e integridad del datamart | [03_Oscar_Principe/BI](03_Oscar_Principe/BI/README.md) | Pendiente |
| Príncipe Altamirano Oscar Sebastian | Big Data | EXP-BD-03 | Detección de inconsistencias mediante PySpark | [03_Oscar_Principe/BigData](03_Oscar_Principe/BigData/README.md) | Pendiente |
| Portugal Goycochea Esperanza Jasmine | Business Intelligence | Por definir | Por completar | [04_Esperanza_Portugal/BI](04_Esperanza_Portugal/BI/README.md) | Pendiente |
| Portugal Goycochea Esperanza Jasmine | Big Data | Por definir | Por completar | [04_Esperanza_Portugal/BigData](04_Esperanza_Portugal/BigData/README.md) | Pendiente |
| Mas Checan Segundo Manuel | Business Intelligence | Por definir | Por completar | [05_Segundo_Mas/BI](05_Segundo_Mas/BI/README.md) | Pendiente |
| Mas Checan Segundo Manuel | Big Data | Por definir | Por completar | [05_Segundo_Mas/BigData](05_Segundo_Mas/BigData/README.md) | Pendiente |

## Resultado de escalabilidad Big Data ya ejecutado

Registro `gold.log_ejecuciones` (evidencia [E-BD-16](../05_evidencias/big_data/E-BD-16_log_ejecuciones_N1_N2_N3.png)):

| Escenario | Filas Silver | Duración Silver (s) | Filas por segundo |
|---|---:|---:|---:|
| N1 (1×) | 18,833 | 38.27 | 492.07 |
| N2 (10×) | 188,330 | 38.02 | 4,953.18 |
| N3 (100×) | 1,883,300 | 31.17 | 60,424.15 |
