CREATE DATABASE Ferreteria_DataMart;
GO

USE Ferreteria_DataMart;
GO

CREATE SCHEMA dm
GO

IF OBJECT_ID(N'dm.Fact_Ventas', N'U') IS NOT NULL DROP TABLE dm.Fact_Ventas;
IF OBJECT_ID(N'dm.Dim_Tiempo', N'U') IS NOT NULL DROP TABLE dm.Dim_Tiempo;
IF OBJECT_ID(N'dm.Dim_Cliente', N'U') IS NOT NULL DROP TABLE dm.Dim_Cliente;
IF OBJECT_ID(N'dm.Dim_Empleado', N'U') IS NOT NULL DROP TABLE dm.Dim_Empleado;
IF OBJECT_ID(N'dm.Dim_Producto', N'U') IS NOT NULL DROP TABLE dm.Dim_Producto;
IF OBJECT_ID(N'dm.Dim_Estado_Venta',N'U') IS NOT NULL DROP TABLE dm.Dim_Estado_Venta;
GO

CREATE TABLE dm.Dim_Tiempo (
    Fecha       DATE         NOT NULL PRIMARY KEY,
    [Año]       INT          NOT NULL,
    Trimestre   TINYINT      NOT NULL,
    Mes         TINYINT      NOT NULL,
    Nombre_Mes  VARCHAR(15)  NOT NULL,
    Dia         TINYINT      NOT NULL,
    Nombre_Dia  VARCHAR(15)  NOT NULL
);
GO

CREATE TABLE dm.Dim_Cliente (
    ID_Cliente       INT           NOT NULL PRIMARY KEY,
    Tipo_Documento   VARCHAR(10)   NULL,
    Numero_Documento BIGINT        NULL,
    Nombre           NVARCHAR(300) NULL,
    Direccion        NVARCHAR(500) NULL
);
GO

CREATE TABLE dm.Dim_Empleado (
    ID_Empleado   INT          NOT NULL PRIMARY KEY,
    Nombre        VARCHAR(200) NOT NULL,
    DNI           CHAR(8)      NOT NULL,
    Cargo         VARCHAR(100) NULL,
    Fecha_Ingreso DATE         NULL
);
GO

CREATE TABLE dm.Dim_Producto (
    ID_Producto      INT           NOT NULL PRIMARY KEY,
    Nombre_Producto  NVARCHAR(300) NOT NULL,
    ID_Categoria     INT           NOT NULL,
    Nombre_Categoria NVARCHAR(100) NOT NULL,
    Precio_Lista     DECIMAL(10,2) NULL,
    Stock            INT           NULL
);
GO

CREATE TABLE dm.Dim_Estado_Venta (
    ID_Estado INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
    Estado    VARCHAR(20)       NOT NULL UNIQUE
);
GO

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
GO

CREATE INDEX IX_Fact_Fecha    ON dm.Fact_Ventas(Fecha);
CREATE INDEX IX_Fact_Cliente  ON dm.Fact_Ventas(ID_Cliente);
CREATE INDEX IX_Fact_Empleado ON dm.Fact_Ventas(ID_Empleado);
CREATE INDEX IX_Fact_Estado   ON dm.Fact_Ventas(ID_Estado);
CREATE INDEX IX_Fact_Producto ON dm.Fact_Ventas(ID_Producto);
CREATE INDEX IX_Fact_Venta    ON dm.Fact_Ventas(ID_Venta);
GO

DECLARE @Inicio DATE, @Fin DATE;
SELECT @Inicio = DATEFROMPARTS(YEAR(MIN(Fecha_Venta)), 1, 1),
       @Fin    = DATEFROMPARTS(YEAR(MAX(Fecha_Venta)), 12, 31)
FROM Ferreteria.dbo.Ventas;

;WITH Calendario AS (SELECT @Inicio AS Fecha UNION ALL SELECT DATEADD(DAY, 1, Fecha) FROM Calendario WHERE Fecha < @Fin)
INSERT INTO dm.Dim_Tiempo (Fecha, [Año], Trimestre, Mes, Nombre_Mes, Dia, Nombre_Dia)
SELECT Fecha, YEAR(Fecha), DATEPART(QUARTER, Fecha), MONTH(Fecha),
    CHOOSE(MONTH(Fecha), 'Enero','Febrero','Marzo','Abril','Mayo','Junio', 'Julio','Agosto','Septiembre','Octubre','Noviembre','Diciembre'),
    DAY(Fecha), CHOOSE((DATEDIFF(DAY, '19000101', Fecha) % 7) + 1, 'Lunes','Martes','Miércoles','Jueves','Viernes','Sábado','Domingo') FROM Calendario
OPTION (MAXRECURSION 0);
GO

INSERT INTO dm.Dim_Cliente (ID_Cliente, Tipo_Documento, Numero_Documento, Nombre, Direccion)
SELECT ID_Cliente, Tipo_Documento, Numero_Documento, Nombre, Direccion
FROM Ferreteria.dbo.Clientes;
GO

INSERT INTO dm.Dim_Empleado (ID_Empleado, Nombre, DNI, Cargo, Fecha_Ingreso)
SELECT ID_Empleado, Nombre, DNI, Cargo, Fecha_Ingreso
FROM Ferreteria.dbo.Empleados;
GO

INSERT INTO dm.Dim_Producto (ID_Producto, Nombre_Producto, ID_Categoria, Nombre_Categoria, Precio_Lista, Stock)
SELECT p.ID_Producto, p.Nombre_Producto, p.ID_Categoria, c.Nombre_Categoria, p.Precio_Unitario, p.Stock
FROM Ferreteria.dbo.Productos  p
JOIN Ferreteria.dbo.Categorias c ON c.ID_Categoria = p.ID_Categoria;
GO

INSERT INTO dm.Dim_Estado_Venta (Estado)
SELECT DISTINCT Estado
FROM Ferreteria.dbo.Ventas
ORDER BY Estado;
GO

INSERT INTO dm.Fact_Ventas (ID_Detalle, ID_Venta, Fecha, ID_Cliente, ID_Empleado, ID_Estado, ID_Producto, Cantidad, Precio_Unitario, Subtotal, Descuento, Total)
SELECT d.ID_Detalle, v.ID_Venta, CAST(v.Fecha_Venta AS DATE), v.ID_Cliente, v.ID_Empleado, e.ID_Estado, d.ID_Producto, d.Cantidad, d.Precio_Unitario, d.Subtotal, 0, d.Subtotal - 0
FROM Ferreteria.dbo.Detalle_Venta d
JOIN Ferreteria.dbo.Ventas v ON v.ID_Venta = d.ID_Venta
JOIN dm.Dim_Estado_Venta e ON e.Estado = v.Estado;
GO


SELECT 'Dim_Tiempo' AS Tabla, COUNT(*) AS Filas FROM dm.Dim_Tiempo
UNION ALL SELECT 'Dim_Cliente',COUNT(*) FROM dm.Dim_Cliente
UNION ALL SELECT 'Dim_Empleado', COUNT(*) FROM dm.Dim_Empleado
UNION ALL SELECT 'Dim_Producto', COUNT(*) FROM dm.Dim_Producto
UNION ALL SELECT 'Dim_Estado_Venta', COUNT(*) FROM dm.Dim_Estado_Venta
UNION ALL SELECT 'Fact_Ventas', COUNT(*) FROM dm.Fact_Ventas;

SELECT (SELECT SUM(Total)    FROM dm.Fact_Ventas)
     - (SELECT SUM(Subtotal) FROM Ferreteria.dbo.Detalle_Venta) AS Diferencia;
GO

SELECT t.[Año], t.Trimestre, p.Nombre_Categoria, SUM(f.Cantidad) AS Unidades, SUM(f.Total) AS Total_Vendido
FROM dm.Fact_Ventas f JOIN dm.Dim_Tiempo t ON t.Fecha = f.Fecha JOIN dm.Dim_Producto p ON p.ID_Producto = f.ID_Producto
JOIN dm.Dim_Estado_Venta e ON e.ID_Estado = f.ID_Estado WHERE e.Estado = 'Pagado' GROUP BY t.[Año], t.Trimestre, p.Nombre_Categoria 
ORDER BY t.[Año], t.Trimestre, Total_Vendido DESC;




--Para comprobar que los datos pasaron de forma exacta y que no hay pérdidas de información--
SELECT 'Dim_Tiempo' AS Tabla, COUNT(*) AS Filas FROM dm.Dim_Tiempo
UNION ALL SELECT 'Dim_Cliente', COUNT(*) FROM dm.Dim_Cliente
UNION ALL SELECT 'Dim_Empleado', COUNT(*) FROM dm.Dim_Empleado
UNION ALL SELECT 'Dim_Producto', COUNT(*) FROM dm.Dim_Producto
UNION ALL SELECT 'Dim_Estado_Venta', COUNT(*) FROM dm.Dim_Estado_Venta
UNION ALL SELECT 'Fact_Ventas', COUNT(*) FROM dm.Fact_Ventas;
GO

-- 2. Prueba de Cuadre Financiero (El resultado de "Diferencia" debe ser 0.00)
SELECT (SELECT SUM(Total)    FROM dm.Fact_Ventas)
     - (SELECT SUM(Subtotal) FROM Ferreteria.dbo.Detalle_Venta) AS Diferencia;
GO
