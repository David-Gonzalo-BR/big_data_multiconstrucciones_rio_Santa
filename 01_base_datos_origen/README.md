# Base de datos de origen

`Ferreteria_BD_anonimizada.sql` crea la base transaccional **Ferreteria** en SQL Server 2022 con 9 tablas: Categorias, Productos, Clientes, Empleados, Proveedores, Ventas, Detalle_Venta, Compras y Detalle_Compra.

## Anonimización

| Tabla | Campo | Tratamiento |
|---|---|---|
| Clientes | Nombre | `CLIENTE 00001`, `CLIENTE 00002`, … |
| Clientes | Numero_Documento | Número ficticio con la misma longitud; un mismo documento original siempre recibe el mismo valor ficticio |
| Clientes | Direccion | `DIRECCION ANONIMIZADA` (los valores NULL se conservan) |
| Empleados | Nombre, DNI, Telefono | `EMPLEADO 01` a `EMPLEADO 09`, DNI y teléfono ficticios |

Los identificadores, cantidades, fechas e importes no se modifican, por lo que el ETL, los indicadores y la reconciliación producen los mismos resultados que con los datos originales.
