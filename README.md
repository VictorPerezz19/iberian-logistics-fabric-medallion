# Iberian Cloud Logistics & E-Commerce S.L. — Medallion Polyglot en Microsoft Fabric

Este es mi caso práctico del Máster en Big Data & IA (TAJAMAR). Partía de un ejercicio pensado para Azure Databricks y lo he adaptado a **Microsoft Fabric** (prueba de 60 días), manteniendo la arquitectura Medallion Polyglot sobre Delta Lake. Para los puntos extra lo he ampliado con ingesta en tiempo real y una Fabric App publicada.

**Autor:** Víctor Pérez Martínez

## Qué hay en la carpeta

| Archivo | Qué es |
|---|---|
| `Caso_Practico_Medallion_Fabric.ipynb` | Mi notebook completo, ejecutado (35 celdas, sin errores) |
| `Informe_Ejecutivo_Medallion_Fabric.pdf` | El informe, con resultados, capturas y conclusiones |
| `RPT_Iberian_Logistics.pbix` | El informe de Power BI (conexión dinámica al modelo semántico Direct Lake) |
| `capturas/` | Las capturas que uso como evidencia (tabla de abajo) |

| Captura | Qué se ve |
|---|---|
| `01_SparkUI_Executors.png` | Spark UI, pestaña Executors |
| `02_PowerBI_P1_Comercial_Ventas.png` | Dashboard, página 1 |
| `03_PowerBI_P2_Operaciones_SLA.png` | Dashboard, página 2 |
| `04_PowerBI_P3_Fidelizacion_RFM.png` | Dashboard, página 3 |
| `05_Streaming_Tiempo_Real.png` | Ejecución del Structured Streaming |
| `06_Fabric_App_Publicada.png` | La app publicada, vista como usuario final |

## Lo que monté en Fabric

- Área de trabajo: `WS_Iberian_Logistics`
- Lakehouse: `LH_Iberian_Logistics`
- Notebook: `Caso_Practico_Medallion_Fabric`
- Modelo semántico: `SM_Iberian_Logistics` (Direct Lake)
- Informe: `RPT_Iberian_Logistics` (3 páginas)
- Aplicación: `App_Iberian_Cloud_Logistics`

## Arquitectura

```mermaid
flowchart LR
    subgraph Landing["OneLake (Files/)"]
        J1["raw_customers.json\nraw_orders_shipments.json"]
        J2["landing_stream/\n(micro-lotes JSON cada 5s)"]
    end

    subgraph Bronze["Capa Bronze (PySpark)"]
        B1["bronze_customers\nbronze_orders_shipments"]
    end

    subgraph Silver["Capa Silver"]
        S1["Scala Dataset[T] + JAR\nsilver_customers\nsilver_orders_shipments"]
        S2["Structured Streaming\nsilver_orders_stream\n(checkpoint OneLake)"]
    end

    subgraph Gold["Capa Gold (PySpark + SQL)"]
        G1["gold_dm_sales_performance\ngold_dm_logistics_sla\ngold_dm_customer_360_rfm\n(OPTIMIZE + ZORDER)"]
    end

    subgraph Consumo["Consumo BI"]
        PBI["Modelo Semántico\nDirect Lake"]
        APP["Fabric App\nApp_Iberian_Cloud_Logistics"]
    end

    J1 --> B1 --> S1 --> G1 --> PBI --> APP
    J2 --> S2
```

| Capa | Lenguaje | Qué hago |
|---|---|---|
| Bronze | PySpark | Leo los JSON sucios de `Files/`, añado columnas de auditoría, hago `repartition(4)` y audito la calidad. Salida: `bronze_customers`, `bronze_orders_shipments` |
| Silver | Scala (`Dataset[T]`) | Limpieza tipada, deduplicación, imputación de nulos, métricas SLA e integridad referencial con `joinWith`. Salida: `silver_customers`, `silver_orders_shipments` |
| Gold | PySpark + Spark SQL | Tres Datamarts (`gold_dm_sales_performance`, `gold_dm_logistics_sla`, `gold_dm_customer_360_rfm`) y optimización con `OPTIMIZE` + `ZORDER BY` |
| Consumo | Power BI (Direct Lake) | Dashboard de 3 páginas y Fabric App |

Cambios respecto a Databricks: uso rutas OneLake (`Files/`, `Tables/`) en lugar de `dbfs:/`, `notebookutils.fs` en lugar de `dbutils.fs`, el Lakehouse en lugar de `hive_metastore` y los magics `%%pyspark`, `%%spark` y `%%sql`. En Scala, las `case class` y `SilverRules` se compilan a un JAR dentro del propio notebook, porque si no el REPL de Fabric no deja generar el encoder de `Dataset[T]`.

## Extensión a producción

- **Streaming (sección 7 del notebook):** un productor en Python escribe micro-lotes JSON, con pedidos válidos y sucios, en `Files/iberian_logistics_polyglot/landing_stream/`. Con `spark.readStream` y un esquema `StructType` los leo, añado `_ingestion_timestamp` y `_source_file`, filtro `quantity > 0`, `unit_price > 0` y `customer_id` no nulo, y escribo en la tabla Delta `silver_orders_stream` con checkpoint en `Files/iberian_logistics_polyglot/checkpoints/orders_stream` y `trigger(processingTime="5 seconds")`. En mi ejecución salieron 36 pedidos, entraron 24 válidos y no se coló ninguno sucio.
- **Fabric Apps:** publiqué `App_Iberian_Cloud_Logistics` con `RPT_Iberian_Logistics`, y las tres páginas del informe son la navegación de la app.

## Cómo reproducirlo

1. Crea un área de trabajo y un Lakehouse en Fabric. No hace falta subir datos: el notebook genera él mismo los JSON sucios (`raw_customers.json` y `raw_orders_shipments.json`) en `Files/iberian_logistics_polyglot/landing_json` cuando llega a la sección Bronze.
2. Importa `Caso_Practico_Medallion_Fabric.ipynb` y asócialo al Lakehouse como predeterminado.
3. **Cambia los GUID de la celda 2 (`%%configure -f`).** La ruta de `spark.jars` (`abfss://<GUID del área de trabajo>@onelake.dfs.fabric.microsoft.com/<GUID del Lakehouse>/Files/iberian_logistics_polyglot/libs/iberian-silver.jar`) lleva los GUID de mi entorno. Si no los sustituyes por los tuyos, esa celda falla.
4. Ejecuta las celdas en orden. La celda 1 compila y guarda `iberian-silver.jar` en el Lakehouse, la 2 lo carga y reinicia la sesión de Spark, y el resto construye Bronze, Silver, Gold y la parte de streaming (la celda 7.1 va antes que la 7.2).
5. Crea el modelo semántico en modo Direct Lake sobre las tablas Gold y abre `RPT_Iberian_Logistics.pbix` (o recrea el informe).
6. Crea la aplicación desde el área de trabajo con «Crear aplicación», añade el informe y publícala.

## Resultado

**La Fabric App publicada**, vista como usuario final:

![App_Iberian_Cloud_Logistics publicada](capturas/06_Fabric_App_Publicada.png)

**La ingesta en tiempo real con Structured Streaming:**

![Streaming en tiempo real](capturas/05_Streaming_Tiempo_Real.png)

## Despliegue

La aplicación está publicada en Microsoft Fabric (prueba de 60 días):

- **URL:** [App_Iberian_Cloud_Logistics](https://app.fabric.microsoft.com/Redirect?action=OpenApp&appId=f21147f5-42b8-40f0-a498-5af04bfa3c34&ctid=68519e48-83f3-435f-a38a-1a7aa77ba987&experience=fabric-developer) *(requiere cuenta de la organización)*
- **Aplicación:** `App_Iberian_Cloud_Logistics`, en el área de trabajo `WS_Iberian_Logistics`
- **Acceso:** solo desde mi cuenta de la organización y los usuarios del área de trabajo. Para verla hace falta iniciar sesión en Fabric con acceso a ese tenant

