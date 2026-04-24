# Explicación Detallada del DAG Maestro ETL (WAP)

Este documento detalla las acciones técnicas y de negocio que se ejecutan dentro de cada una de las tareas definidas en el archivo `dag_maestro_etl.py`, siguiendo el patrón **WAP (Write-Audit-Publish)**.

---

### 1. `write_to_audit` (Fase WRITE)
Es el punto de entrada de los datos al ecosistema desde fuentes externas.
*   **Conexión Resiliente:** Se conecta a la API REST utilizando la función `fetch_with_retry`, que implementa un backoff exponencial para manejar errores de red o límites de tasa (429 y 500).
*   **Limpieza:** Ejecuta un `TRUNCATE` en la tabla `audit.raw_transactions` para asegurar que la zona de auditoría solo contenga los datos de la ejecución actual.
*   **Extracción Paginada:** Itera sobre las páginas de la API (100 registros por página), procesando metadatos para conocer el total.
*   **Carga Cruda:** Inserta los datos directamente en PostgreSQL sin transformaciones pesadas, actuando como una "zona de aterrizaje" (Landing Zone).

### 2. `monitor_freshness` (Fase MONITOR)
Verifica que los datos capturados sean actuales para evitar procesar información obsoleta.
*   **Cálculo de Lag:** Consulta el valor máximo de `ingested_at` en la tabla de auditoría.
*   **Clasificación de Estado:** Etiqueta la carga como `FRESH` (<2h), `STALE` (<6h) o `MISSING` basándose en el tiempo transcurrido.
*   **Observabilidad:** Registra el estado en `audit.data_freshness_monitor`, alimentando vistas para dashboards de monitoreo.

### 3. `audit_with_gx` (Fase AUDIT)
Actúa como el control de calidad riguroso antes de permitir el paso a producción.
*   **Pre-check SQL:** Realiza validaciones rápidas de integridad (ej. conteo de nulos en IDs). Si fallan, lanza una `AirflowFailException`.
*   **Suite Crítica:** Ejecuta reglas de **Great Expectations** (unicidad de IDs, pertenencia a sets de monedas/estados). Si una falla, el pipeline se detiene por completo.
*   **Suite de Advertencia:** Ejecuta reglas de negocio menos severas (rangos de montos). Si fallan, registra la alerta pero permite que el flujo continúe.
*   **Logging de Calidad:** Guarda métricas de éxito (success rate) y detalles de fallos en `audit.gx_validation_logs`.

### 4. `publish_with_spark` (Fase PUBLISH)
Realiza el procesamiento pesado y la limpieza de datos utilizando computación distribuida.
*   **Filtrado y Limpieza:** Selecciona solo transacciones con estado `COMPLETED`, montos positivos y usuarios válidos.
*   **Enmascaramiento (PII):** Aplica reglas de seguridad sobre columnas sensibles (como el ID de transacción) utilizando el script externo `masking_transform.py` y archivos de configuración JSON.
*   **Deduplicación:** Realiza un join tipo `left_anti` contra la tabla `prod.raw_transactions` para asegurar que solo se inserten registros que no existían previamente (idempotencia).
*   **Carga a Producción:** Inserta los datos limpios y enriquecidos en el esquema `prod`.

### 5. `materialize_with_dbt` (Fase de Modelado)
Transforma los datos de producción en modelos listos para el consumo analítico.
*   **Ejecución de dbt:** Ejecuta `dbt run` mediante un subproceso, apuntando al proyecto y perfiles configurados.
*   **Construcción de Capas:** Genera las capas de `staging`, `development` (enmascarado extra), `intermediate` (métricas calculadas) y `analytics` (tablas de hechos y dimensiones).
*   **Validación de Ejecución:** Captura los logs de dbt; cualquier error en el modelado SQL marca la tarea como fallida en Airflow.

### 6. `record_lineage` (Fase de Linaje)
Garantiza la trazabilidad total de la información.
*   **Estrategia Always-Run:** Se ejecuta siempre (`all_done`), permitiendo rastrear el flujo incluso si hubo fallos parciales.
*   **Mapeo de Grafo:** Define los nodos (fuentes, tablas, modelos dbt) y los bordes (procesos Spark, transformaciones dbt).
*   **Persistencia de Trazabilidad:** Inserta la estructura del flujo en `audit.data_lineage` con un ID único de ejecución, permitiendo auditorías de cumplimiento (GDPR/LDPD).

---
*Generado automáticamente por Gemini Code Assist - 2026*