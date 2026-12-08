# Taller ETL Databricks – Retail Andino 360

Pipeline Medallion (Bronze, Silver, Gold) en Databricks Free Edition con controles de calidad, cuarentena con `reason_code`, MERGE incremental idempotente, conciliación por lote y orquestación con Jobs.

**Universidad de las Fuerzas Armadas ESPE** · Modelado Avanzado de Base de Datos · NRC 36588 · Grupo 2

**Integrantes:** Barrionuevo Camila · García Nicolás · Guevara Daniel

## Resultado

| Prueba | Resultado |
| --- | --- |
| Conciliación por lote (N_origen = aceptados + rechazados + duplicados) | 11 101 = 10 643 + 450 + 8 |
| Idempotencia del lote 02 (repetido) | MERGE 0 insertados / 0 actualizados, misma huella de contenido |
| Conciliación monetaria Silver vs Gold (tolerancia 0,01 USD) | 6 de 6 métricas con diferencia 0,00 |
| Job con 5 tareas dependientes | Ejecución exitosa, falla simulada con reintento y repair run |

## Estructura

```
notebooks/   00_Config.py … 06_Validacion.py (formato fuente de Databricks)
dashboard/   andina-dashboard.lvdash.json (importable) y captura en PDF 
job/         Definición del Job retail_andino_360_pipeline
```

## Notebooks

| Notebook | Fase | Contenido |
| --- | --- | --- |
| 00_Config | Común | Parámetros, lectura sin inferencia, bitácora, reglas Silver y MERGE |
| 01_Descubrimiento | A | Perfilado, contratos, diccionario, matriz de reglas, conciliación esperada |
| 02_Bronze | B | Ingesta fiel con `source_file`, `batch_id`, `ingest_ts`, SHA-256 (solo append) |
| 03_Silver | C | Normalización, cuarentena, descartes, métricas de calidad |
| 04_Incremental | D | Lote 02, MERGE con precedencia, prueba de idempotencia |
| 05_Gold | E | Dimensiones, hechos, KPI, conciliación Silver-Gold |
| 06_Validacion | F | 6 chequeos automáticos; falla el Job si uno no pasa |

## Cómo reproducir

1. Crear en Databricks el catálogo `workspace` con los esquemas `bronze`, `silver`, `gold` y `control`, y el Volume `workspace.bronze.taller_retail`.
2. Subir `Taller_ETL_Databricks.zip` (datos del taller) al Volume.
3. Importar los notebooks en una misma carpeta y ejecutar `01_Descubrimiento`.
4. Crear el Job con las tareas `02_Bronze → 03_Silver → 04_Incremental → 05_Gold → 06_Validacion` (cómputo serverless) y los parámetros `job_run_id = {{job.run_id}}` y `forzar_error = false`.
5. Importar el dashboard desde `dashboard/`.

Los datos son sintéticos y los entrega el docente; no se incluyen en el repositorio. Este repositorio no contiene credenciales ni tokens.
