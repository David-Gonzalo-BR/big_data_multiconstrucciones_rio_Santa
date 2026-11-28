/* ETL de Multiconstrucciones Río Santa S.A.C. - SQL Server 2022
   Fuente: Ferreteria (dbo). Destino: Ferreteria_DataMart (dm).
   Carga completa, por lotes, con una sola tabla de hechos y cinco dimensiones.
   Ejecutar en SSMS en una instancia que contenga la base Ferreteria.
   Hacer copia de seguridad del Data Mart antes de ejecutar. No modifica el origen.
   Conserva los atributos personales del esquema original para uso local restringido.
   No publicar ni importar a reportes compartidos DNI, documentos, nombres o direcciones.
*/
IF DB_ID(N'Ferreteria_DataMart') IS NULL
    EXEC(N'CREATE DATABASE Ferreteria_DataMart');
GO
USE Ferreteria_DataMart;
GO
IF SCHEMA_ID(N'dm') IS NULL EXEC(N'CREATE SCHEMA dm');
GO
-- 1. Crear las tablas originales solo si faltan. No elimina tablas existentes.
IF OBJECT_ID(N'dm.Dim_Tiempo', N'U') IS NULL
BEGIN
CREATE TABLE dm.Dim_Tiempo (
    Fecha       DATE         NOT NULL PRIMARY KEY,
    [Año]       INT          NOT NULL,
    Trimestre   TINYINT      NOT NULL,
    Mes         TINYINT      NOT NULL,
    Nombre_Mes  VARCHAR(15)  NOT NULL,
    Dia         TINYINT      NOT NULL,
    Nombre_Dia  VARCHAR(15)  NOT NULL
);
END;
GO

IF OBJECT_ID(N'dm.Dim_Cliente', N'U') IS NULL
BEGIN
CREATE TABLE dm.Dim_Cliente (
    ID_Cliente       INT           NOT NULL PRIMARY KEY,
    Tipo_Documento   VARCHAR(10)   NULL,
    Numero_Documento BIGINT        NULL,
    Nombre           NVARCHAR(300) NULL,
    Direccion        NVARCHAR(500) NULL
);
END;
GO

IF OBJECT_ID(N'dm.Dim_Empleado', N'U') IS NULL
BEGIN
CREATE TABLE dm.Dim_Empleado (
    ID_Empleado   INT          NOT NULL PRIMARY KEY,
    Nombre        VARCHAR(200) NOT NULL,
    DNI           CHAR(8)      NOT NULL,
    Cargo         VARCHAR(100) NULL,
    Fecha_Ingreso DATE         NULL
);
END;
GO

IF OBJECT_ID(N'dm.Dim_Producto', N'U') IS NULL
BEGIN
CREATE TABLE dm.Dim_Producto (
    ID_Producto      INT           NOT NULL PRIMARY KEY,
    Nombre_Producto  NVARCHAR(300) NOT NULL,
    ID_Categoria     INT           NOT NULL,
    Nombre_Categoria NVARCHAR(100) NOT NULL,
    Precio_Lista     DECIMAL(10,2) NULL,
    Stock            INT           NULL
);
END;
GO

IF OBJECT_ID(N'dm.Dim_Estado_Venta', N'U') IS NULL
BEGIN
CREATE TABLE dm.Dim_Estado_Venta (
    ID_Estado INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
    Estado    VARCHAR(20)       NOT NULL UNIQUE
);
END;
GO

IF OBJECT_ID(N'dm.Fact_Ventas', N'U') IS NULL
BEGIN
CREATE TABLE dm.Fact_Ventas (
    ID_Detalle      INT           NOT NULL PRIMARY KEY,
    ID_Venta        INT           NOT NULL,
    Fecha           DATE          NOT NULL,
    ID_Cliente      INT           NOT NULL,
    ID_Empleado     INT           NULL,
    ID_Estado       INT           NOT NULL,
    ID_Producto     INT           NOT NULL,
    Cantidad        INT           NOT NULL,
    Precio_Unitario DECIMAL(10,2) NOT NULL,
    Subtotal        DECIMAL(10,2) NOT NULL,
    Descuento       DECIMAL(10,2) NOT NULL DEFAULT 0,
    Total           DECIMAL(10,2) NOT NULL,

    CONSTRAINT FK_Fact_Tiempo   FOREIGN KEY (Fecha)       REFERENCES dm.Dim_Tiempo(Fecha),
    CONSTRAINT FK_Fact_Cliente  FOREIGN KEY (ID_Cliente)  REFERENCES dm.Dim_Cliente(ID_Cliente),
    CONSTRAINT FK_Fact_Empleado FOREIGN KEY (ID_Empleado) REFERENCES dm.Dim_Empleado(ID_Empleado),
    CONSTRAINT FK_Fact_Estado   FOREIGN KEY (ID_Estado)   REFERENCES dm.Dim_Estado_Venta(ID_Estado),
    CONSTRAINT FK_Fact_Producto FOREIGN KEY (ID_Producto) REFERENCES dm.Dim_Producto(ID_Producto)
);
END;
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dm.Fact_Ventas') AND name = N'IX_Fact_Fecha')
    CREATE INDEX IX_Fact_Fecha    ON dm.Fact_Ventas(Fecha);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dm.Fact_Ventas') AND name = N'IX_Fact_Cliente')
    CREATE INDEX IX_Fact_Cliente  ON dm.Fact_Ventas(ID_Cliente);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dm.Fact_Ventas') AND name = N'IX_Fact_Empleado')
    CREATE INDEX IX_Fact_Empleado ON dm.Fact_Ventas(ID_Empleado);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dm.Fact_Ventas') AND name = N'IX_Fact_Estado')
    CREATE INDEX IX_Fact_Estado   ON dm.Fact_Ventas(ID_Estado);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dm.Fact_Ventas') AND name = N'IX_Fact_Producto')
    CREATE INDEX IX_Fact_Producto ON dm.Fact_Ventas(ID_Producto);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dm.Fact_Ventas') AND name = N'IX_Fact_Venta')
    CREATE INDEX IX_Fact_Venta    ON dm.Fact_Ventas(ID_Venta);
GO

-- 2. Tablas técnicas de auditoría (no son hechos ni dimensiones).
IF OBJECT_ID(N'dm.ETL_Auditoria', N'U') IS NULL
BEGIN
    CREATE TABLE dm.ETL_Auditoria (
        ID_Ejecucion BIGINT IDENTITY(1,1) PRIMARY KEY,
        Inicio DATETIME2(3) NOT NULL DEFAULT SYSDATETIME(),
        Fin DATETIME2(3) NULL,
        Estado VARCHAR(20) NOT NULL,
        Filas_Origen BIGINT NULL,
        Filas_Cargadas BIGINT NOT NULL DEFAULT 0,
        Detalles_Rechazados BIGINT NULL,
        Incidencias BIGINT NULL,
        Importe_Origen DECIMAL(38,2) NULL,
        Importe_Destino DECIMAL(38,2) NULL,
        Mensaje NVARCHAR(2048) NULL
    );
END;
GO
IF OBJECT_ID(N'dm.ETL_Rechazos', N'U') IS NULL
BEGIN
    CREATE TABLE dm.ETL_Rechazos (
        ID_Rechazo BIGINT IDENTITY(1,1) PRIMARY KEY,
        ID_Ejecucion BIGINT NOT NULL REFERENCES dm.ETL_Auditoria(ID_Ejecucion),
        Entidad VARCHAR(30) NOT NULL,
        ID_Registro INT NOT NULL,
        Motivo NVARCHAR(500) NOT NULL
    );
END;
GO

-- 3. Consulta complementaria de compras (vista, no tabla de hechos física).
--    Una fila por fecha de compra; usa las cabeceras para no duplicar importes.
CREATE OR ALTER VIEW dm.vw_Compras_Resumen AS
SELECT CAST(Fecha_Compra AS DATE) AS Fecha,
       SUM(Total) AS Egresos_Referenciales
FROM Ferreteria.dbo.Compras
GROUP BY CAST(Fecha_Compra AS DATE);
GO

-- 4. Procedimiento que automatiza el ETL completo.
CREATE OR ALTER PROCEDURE dm.usp_Cargar_DataMart
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    IF @@TRANCOUNT <> 0
        THROW 51000, N'Ejecutar el ETL fuera de una transacción externa.', 1;
    -- Mantiene estable la lectura de la fuente durante la carga.
    SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;

    DECLARE @ID BIGINT, @Origen BIGINT, @Cargadas BIGINT = 0,
            @Rechazadas BIGINT, @Incidencias BIGINT,
            @ImporteOrigen DECIMAL(38,2), @ImporteDestino DECIMAL(38,2),
            @Inicio DATE, @Fin DATE, @MinFecha DATE, @MaxFecha DATE,
            @Lock INT;

    INSERT INTO dm.ETL_Auditoria(Estado) VALUES ('EN_PROCESO');
    SET @ID = CONVERT(BIGINT, SCOPE_IDENTITY());

    BEGIN TRY
        BEGIN TRANSACTION;
        EXEC @Lock = sys.sp_getapplock
            @Resource = N'dm.usp_Cargar_DataMart', @LockMode = 'Exclusive',
            @LockOwner = 'Transaction', @LockTimeout = 30000;
        IF @Lock < 0 THROW 51001, N'No se obtuvo el bloqueo de carga ETL.', 1;

        -- E: extracción y T: limpieza de catálogos.
        SELECT ID_Cliente,
               NULLIF(LTRIM(RTRIM(Tipo_Documento)), '') AS Tipo_Documento,
               Numero_Documento,
               NULLIF(LTRIM(RTRIM(Nombre)), N'') AS Nombre,
               NULLIF(LTRIM(RTRIM(Direccion)), N'') AS Direccion
        INTO #Clientes FROM Ferreteria.dbo.Clientes;

        SELECT ID_Empleado, LTRIM(RTRIM(Nombre)) AS Nombre, DNI,
               NULLIF(LTRIM(RTRIM(Cargo)), '') AS Cargo, Fecha_Ingreso
        INTO #Empleados FROM Ferreteria.dbo.Empleados;

        SELECT p.ID_Producto, LTRIM(RTRIM(p.Nombre_Producto)) AS Nombre_Producto,
               p.ID_Categoria, LTRIM(RTRIM(c.Nombre_Categoria)) AS Nombre_Categoria,
               p.Precio_Unitario AS Precio_Lista, p.Stock
        INTO #Productos FROM Ferreteria.dbo.Productos p
        LEFT JOIN Ferreteria.dbo.Categorias c ON c.ID_Categoria = p.ID_Categoria;

        SELECT ID_Venta, ID_Cliente, ID_Empleado,
               CAST(Fecha_Venta AS DATE) AS Fecha, Total,
               CASE UPPER(LTRIM(RTRIM(Estado)))
                   WHEN 'PAGADO' THEN 'Pagado'
                   WHEN 'PENDIENTE' THEN 'Pendiente'
                   WHEN 'ANULADO' THEN 'Anulado'
                   ELSE NULL END AS Estado
        INTO #Ventas FROM Ferreteria.dbo.Ventas;

        SELECT ID_Detalle, ID_Venta, ID_Producto, Cantidad, Precio_Unitario, Subtotal
        INTO #Detalles FROM Ferreteria.dbo.Detalle_Venta;

        SELECT @Origen = COUNT_BIG(*), @ImporteOrigen = COALESCE(SUM(CONVERT(DECIMAL(38,2),Subtotal)),0)
        FROM #Detalles;
        IF @Origen = 0 THROW 51002, N'La fuente no tiene detalles de venta. Se conserva el Data Mart anterior.', 1;

        -- Perfilado y validación: una incidencia por detalle inválido.
        SELECT d.ID_Detalle, d.ID_Venta, v.Fecha, v.ID_Cliente, v.ID_Empleado,
               v.Estado, d.ID_Producto, d.Cantidad, d.Precio_Unitario, d.Subtotal,
               CASE
                 WHEN v.ID_Venta IS NULL THEN N'Cabecera de venta inexistente'
                 WHEN c.ID_Cliente IS NULL THEN N'Cliente inexistente'
                 WHEN v.ID_Empleado IS NOT NULL AND e.ID_Empleado IS NULL THEN N'Empleado inexistente'
                 WHEN p.ID_Producto IS NULL OR p.Nombre_Categoria IS NULL THEN N'Producto o categoría inexistente'
                 WHEN v.Estado IS NULL THEN N'Estado fuera del dominio permitido'
                 WHEN d.Cantidad IS NULL OR d.Cantidad <= 0 THEN N'Cantidad inválida'
                 WHEN d.Precio_Unitario IS NULL OR d.Precio_Unitario < 0 OR d.Subtotal IS NULL OR d.Subtotal < 0 THEN N'Importe inválido'
                 WHEN CONVERT(DECIMAL(19,2),d.Cantidad) * d.Precio_Unitario <> d.Subtotal THEN N'Subtotal no coincide con cantidad por precio'
                 ELSE NULL
               END AS Motivo
        INTO #FactPreparada
        FROM #Detalles d
        LEFT JOIN #Ventas v ON v.ID_Venta = d.ID_Venta
        LEFT JOIN #Clientes c ON c.ID_Cliente = v.ID_Cliente
        LEFT JOIN #Empleados e ON e.ID_Empleado = v.ID_Empleado
        LEFT JOIN #Productos p ON p.ID_Producto = d.ID_Producto;

        INSERT INTO dm.ETL_Rechazos(ID_Ejecucion,Entidad,ID_Registro,Motivo)
        SELECT @ID,'Detalle_Venta',ID_Detalle,Motivo FROM #FactPreparada WHERE Motivo IS NOT NULL;
        SELECT @Rechazadas = COUNT_BIG(*) FROM #FactPreparada WHERE Motivo IS NOT NULL;

        -- Comprobar también las cabeceras, incluso si no tienen detalles.
        INSERT INTO dm.ETL_Rechazos(ID_Ejecucion,Entidad,ID_Registro,Motivo)
        SELECT @ID,'Ventas',v.ID_Venta,N'Cabecera sin detalles o total distinto a la suma de subtotales'
        FROM #Ventas v
        LEFT JOIN #Detalles d ON d.ID_Venta = v.ID_Venta
        GROUP BY v.ID_Venta,v.Total
        HAVING COUNT(d.ID_Detalle)=0 OR v.Total <> SUM(CONVERT(DECIMAL(38,2),d.Subtotal));

        INSERT INTO dm.ETL_Rechazos(ID_Ejecucion,Entidad,ID_Registro,Motivo)
        SELECT @ID,'Productos',ID_Producto,N'Categoría inexistente o nombre de producto/categoría vacío'
        FROM #Productos WHERE Nombre_Categoria IS NULL OR Nombre_Categoria=N'' OR Nombre_Producto=N'';

        INSERT INTO dm.ETL_Rechazos(ID_Ejecucion,Entidad,ID_Registro,Motivo)
        SELECT @ID,'Empleados',ID_Empleado,N'Nombre de empleado vacío'
        FROM #Empleados WHERE Nombre='';

        SELECT @Incidencias = COUNT_BIG(*) FROM dm.ETL_Rechazos WHERE ID_Ejecucion=@ID;

        -- Política de calidad: si hay incidencias, no se publica una carga parcial.
        -- Se guardan los rechazos y se conserva intacta la versión anterior del Data Mart.
        IF @Incidencias > 0
        BEGIN
            UPDATE dm.ETL_Auditoria SET Fin=SYSDATETIME(), Estado='RECHAZADO',
                Filas_Origen=@Origen, Detalles_Rechazados=@Rechazadas, Incidencias=@Incidencias,
                Importe_Origen=@ImporteOrigen, Mensaje=N'Validación fallida; no se sustituyó el Data Mart.'
            WHERE ID_Ejecucion=@ID;
            COMMIT TRANSACTION;
            THROW 51003, N'Hay incidencias de calidad. Revisar dm.ETL_Rechazos.', 1;
        END;

        -- Calendario: años completos que cubren ventas Y compras, incluso fechas sin ventas.
        SELECT @MinFecha=MIN(Fecha), @MaxFecha=MAX(Fecha)
        FROM (SELECT Fecha FROM #Ventas
              UNION ALL SELECT CAST(Fecha_Compra AS DATE) FROM Ferreteria.dbo.Compras) q;
        SET @Inicio=DATEFROMPARTS(YEAR(@MinFecha),1,1);
        SET @Fin=DATEFROMPARTS(YEAR(@MaxFecha),12,31);

        -- L: carga completa. Primero retirar hechos para respetar las claves foráneas.
        -- No se eliminan tablas, índices ni datos de la base de origen.
        DELETE FROM dm.Fact_Ventas;
        DELETE FROM dm.Dim_Tiempo;
        DELETE FROM dm.Dim_Cliente;
        DELETE FROM dm.Dim_Empleado;
        DELETE FROM dm.Dim_Producto;
        -- Mantener las claves IDENTITY de los estados ya existentes.
        DELETE FROM dm.Dim_Estado_Venta WHERE Estado NOT IN ('Pagado','Pendiente','Anulado');
        INSERT INTO dm.Dim_Estado_Venta(Estado)
        SELECT s.Estado FROM (VALUES ('Pagado'),('Pendiente'),('Anulado')) s(Estado)
        WHERE NOT EXISTS (SELECT 1 FROM dm.Dim_Estado_Venta e WHERE e.Estado=s.Estado);

        ;WITH Calendario AS (
            SELECT @Inicio AS Fecha
            UNION ALL SELECT DATEADD(DAY,1,Fecha) FROM Calendario WHERE Fecha < @Fin
        )
        INSERT INTO dm.Dim_Tiempo(Fecha,[Año],Trimestre,Mes,Nombre_Mes,Dia,Nombre_Dia)
        SELECT Fecha,YEAR(Fecha),DATEPART(QUARTER,Fecha),MONTH(Fecha),
            CHOOSE(MONTH(Fecha),'Enero','Febrero','Marzo','Abril','Mayo','Junio','Julio','Agosto','Septiembre','Octubre','Noviembre','Diciembre'),
            DAY(Fecha), CHOOSE(((DATEDIFF(DAY,CONVERT(DATE,'19000101',112),Fecha)%7+7)%7)+1,
                N'Lunes',N'Martes',N'Miércoles',N'Jueves',N'Viernes',N'Sábado',N'Domingo')
        FROM Calendario OPTION (MAXRECURSION 0);

        INSERT INTO dm.Dim_Cliente(ID_Cliente,Tipo_Documento,Numero_Documento,Nombre,Direccion)
        SELECT ID_Cliente,Tipo_Documento,Numero_Documento,Nombre,Direccion FROM #Clientes;
        INSERT INTO dm.Dim_Empleado(ID_Empleado,Nombre,DNI,Cargo,Fecha_Ingreso)
        SELECT ID_Empleado,Nombre,DNI,Cargo,Fecha_Ingreso FROM #Empleados;
        INSERT INTO dm.Dim_Producto(ID_Producto,Nombre_Producto,ID_Categoria,Nombre_Categoria,Precio_Lista,Stock)
        SELECT ID_Producto,Nombre_Producto,ID_Categoria,Nombre_Categoria,Precio_Lista,Stock FROM #Productos;

        -- Descuento no existe en el origen: se conserva en 0 por compatibilidad.
        INSERT INTO dm.Fact_Ventas(ID_Detalle,ID_Venta,Fecha,ID_Cliente,ID_Empleado,ID_Estado,ID_Producto,
                                   Cantidad,Precio_Unitario,Subtotal,Descuento,Total)
        SELECT f.ID_Detalle,f.ID_Venta,f.Fecha,f.ID_Cliente,f.ID_Empleado,e.ID_Estado,f.ID_Producto,
               f.Cantidad,f.Precio_Unitario,f.Subtotal,0,f.Subtotal
        FROM #FactPreparada f JOIN dm.Dim_Estado_Venta e ON e.Estado=f.Estado;

        -- Reconciliación antes de confirmar la transacción.
        SELECT @Cargadas=COUNT_BIG(*),@ImporteDestino=COALESCE(SUM(CONVERT(DECIMAL(38,2),Total)),0)
        FROM dm.Fact_Ventas;
        IF @Cargadas<>@Origen OR @ImporteDestino<>@ImporteOrigen
            THROW 51004, N'Falló la conciliación de conteos o importes. Se revierte la carga.', 1;
        IF EXISTS (SELECT ID_Detalle,Subtotal FROM #Detalles
                   EXCEPT SELECT ID_Detalle,Total FROM dm.Fact_Ventas)
            THROW 51005, N'Falló la conciliación por detalle. Se revierte la carga.', 1;
        IF EXISTS (SELECT 1 FROM dm.Fact_Ventas WHERE Descuento<>0 OR Total<>Subtotal)
            THROW 51006, N'Inconsistencia entre descuento, subtotal y total.', 1;

        UPDATE dm.ETL_Auditoria SET Fin=SYSDATETIME(), Estado='EXITOSO',
            Filas_Origen=@Origen, Filas_Cargadas=@Cargadas, Detalles_Rechazados=@Rechazadas,
            Incidencias=@Incidencias, Importe_Origen=@ImporteOrigen, Importe_Destino=@ImporteDestino,
            Mensaje=N'Carga y conciliación correctas.' WHERE ID_Ejecucion=@ID;
        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF XACT_STATE()<>0 ROLLBACK TRANSACTION;
        UPDATE dm.ETL_Auditoria SET Fin=SYSDATETIME(), Estado='ERROR',
            Filas_Origen=@Origen, Filas_Cargadas=0, Importe_Origen=@ImporteOrigen,
            Mensaje=ERROR_MESSAGE() WHERE ID_Ejecucion=@ID AND Estado='EN_PROCESO';
        THROW;
    END CATCH;

    SELECT ID_Ejecucion,Inicio,Fin,Estado,Filas_Origen,Filas_Cargadas,Detalles_Rechazados,
           Incidencias,Importe_Origen,Importe_Destino,CONVERT(DECIMAL(28,2),Importe_Destino)-CONVERT(DECIMAL(28,2),Importe_Origen) AS Diferencia,
           DATEDIFF_BIG(MILLISECOND,Inicio,Fin) AS Duracion_ms,Mensaje
    FROM dm.ETL_Auditoria WHERE ID_Ejecucion=@ID;
END;
GO

-- 5. Ejecutar la carga inicial (volver a ejecutar solo este EXEC para actualizar).
EXEC dm.usp_Cargar_DataMart;
GO

-- 6. Evidencias de verificación.
SELECT 'Dim_Tiempo' AS Tabla,COUNT_BIG(*) AS Filas FROM dm.Dim_Tiempo
UNION ALL SELECT 'Dim_Cliente',COUNT_BIG(*) FROM dm.Dim_Cliente
UNION ALL SELECT 'Dim_Empleado',COUNT_BIG(*) FROM dm.Dim_Empleado
UNION ALL SELECT 'Dim_Producto',COUNT_BIG(*) FROM dm.Dim_Producto
UNION ALL SELECT 'Dim_Estado_Venta',COUNT_BIG(*) FROM dm.Dim_Estado_Venta
UNION ALL SELECT 'Fact_Ventas',COUNT_BIG(*) FROM dm.Fact_Ventas;

SELECT (SELECT COUNT_BIG(*) FROM Ferreteria.dbo.Detalle_Venta) AS Filas_Origen,
       (SELECT COUNT_BIG(*) FROM dm.Fact_Ventas) AS Filas_DataMart,
       (SELECT CONVERT(DECIMAL(28,2),SUM(Total)) FROM dm.Fact_Ventas)
       - (SELECT CONVERT(DECIMAL(28,2),SUM(Subtotal)) FROM Ferreteria.dbo.Detalle_Venta) AS Diferencia;

SELECT e.Estado, COUNT(DISTINCT f.ID_Venta) AS Numero_Ventas,
       COUNT_BIG(*) AS Detalles, SUM(f.Total) AS Importe
FROM dm.Fact_Ventas f JOIN dm.Dim_Estado_Venta e ON e.ID_Estado=f.ID_Estado
GROUP BY e.Estado;

SELECT * FROM dm.ETL_Auditoria ORDER BY ID_Ejecucion DESC;
SELECT * FROM dm.ETL_Rechazos ORDER BY ID_Rechazo DESC;
GO

-- 7. Consulta para el dashboard financiero: sin agregar Fact_Compras.
--    Agregar ventas y compras por fecha/mes por separado evita multiplicar importes.
;WITH Ingresos AS (
    SELECT f.Fecha, SUM(f.Subtotal) AS Importe
    FROM dm.Fact_Ventas f JOIN dm.Dim_Estado_Venta e ON e.ID_Estado=f.ID_Estado
    WHERE e.Estado='Pagado' GROUP BY f.Fecha
), Mensual AS (
    SELECT t.[Año], t.Mes,
           CONVERT(DECIMAL(28,2),SUM(COALESCE(i.Importe,0))) AS Ingresos_Referenciales,
           CONVERT(DECIMAL(28,2),SUM(COALESCE(c.Egresos_Referenciales,0))) AS Egresos_Referenciales
    FROM dm.Dim_Tiempo t
    LEFT JOIN Ingresos i ON i.Fecha=t.Fecha
    LEFT JOIN dm.vw_Compras_Resumen c ON c.Fecha=t.Fecha
    WHERE t.Fecha >= '20251001' AND t.Fecha < '20261001'
    GROUP BY t.[Año],t.Mes
)
SELECT [Año],Mes,Ingresos_Referenciales,Egresos_Referenciales,
       Ingresos_Referenciales-Egresos_Referenciales AS Balance_Referencial,
       CASE WHEN Egresos_Referenciales>Ingresos_Referenciales
            THEN Egresos_Referenciales-Ingresos_Referenciales ELSE 0 END AS Deficit_Mensual,
       SUM(Ingresos_Referenciales-Egresos_Referenciales) OVER (ORDER BY [Año],Mes ROWS UNBOUNDED PRECEDING) AS Saldo_Acumulado_Referencial
FROM Mensual ORDER BY [Año],Mes;
GO

-- Para prueba de idempotencia: ejecutar tres veces (sin cambiar origen) y revisar auditoría.
-- EXEC dm.usp_Cargar_DataMart;
-- EXEC dm.usp_Cargar_DataMart;
-- EXEC dm.usp_Cargar_DataMart;
-- SELECT TOP (3) * FROM dm.ETL_Auditoria ORDER BY ID_Ejecucion DESC;
-- No se incluye el UPDATE de prueba que sumaba S/ 50 al Total.
