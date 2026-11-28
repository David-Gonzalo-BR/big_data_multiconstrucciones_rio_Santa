# Solución de Business Intelligence

## Componentes

| Archivo | Descripción |
|---|---|
| `sql/01_Ferreteria_DataMart_DDL.sql` | Crea la base `Ferreteria_DataMart`, el esquema `dm`, las dimensiones `Dim_Tiempo`, `Dim_Producto`, `Dim_Cliente`, `Dim_Empleado`, `Dim_Estado_Venta` y la tabla de hechos `Fact_Ventas` |
| `sql/02_ETL_Ferreteria_DataMart.sql` | Extracción desde `Ferreteria`, transformación (fechas, categorías, limpieza de textos) y carga dentro de una transacción con `TRY/CATCH`; incluye la reconciliación origen vs. destino |
| `powerbi/` | Archivo `.pbix` con las medidas DAX y los dashboards |

## Orden de ejecución

1. `01_base_datos_origen/Ferreteria_BD_anonimizada.sql`
2. `sql/01_Ferreteria_DataMart_DDL.sql` (una sola vez)
3. `sql/02_ETL_Ferreteria_DataMart.sql`
4. Abrir el `.pbix`, cambiar el servidor en **Transformar datos → Configuración de origen de datos** y pulsar **Actualizar**.

## Validación esperada

| Control | Resultado |
|---|---|
| Filas en `dm.Fact_Ventas` | 18,111 |
| Importe origen vs. Data Mart | S/ 1,624,689.27 en ambos · diferencia 0.00 |
| Ventas por estado | Pagado 5,401 · Pendiente 359 · Anulado 199 |
