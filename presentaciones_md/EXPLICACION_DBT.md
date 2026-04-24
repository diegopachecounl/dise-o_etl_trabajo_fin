# Detalle de la Tarea: materialize_with_dbt()

Esta tarea es el quinto paso del pipeline definido en `dag_maestro_etl.py`. Su objetivo es orquestar las transformaciones SQL dentro del Data Warehouse (PostgreSQL) utilizando **dbt**.

## 1. ¿De qué se encarga exactamente?

Técnicamente, la tarea ejecuta un subproceso de shell que invoca el comando `dbt run`. Funcionalmente, realiza lo siguiente:

*   **Estandarización:** Toma los datos de `prod.raw_transactions` y les da formato (tipos de datos, nombres de columnas consistentes).
*   **Generación de Capas:** Materializa los datos en diferentes esquemas lógicos (`staging`, `intermediate`, `analytics`).
*   **Cómputo de Métricas:** Calcula indicadores de negocio como el **RFM** (Recency, Frequency, Monetary) para los usuarios.
*   **Seguridad y Privacidad:** Crea vistas enmascaradas y pseudonimizadas para que los analistas no vean datos sensibles (PII).
*   **Garantía de Calidad:** Solo procesa registros que han pasado los filtros de calidad previos (Data Quality Score).

## 2. Los 6 Modelos que Construye

Cuando dbt se ejecuta, construye los siguientes modelos en orden de dependencia:

1.  **`stg_raw_transactions` (Staging):** Limpieza inicial y categorización por "tiers" de calidad.
2.  **`dim_users` (Analytics):** Una dimensión de usuarios enriquecida con segmentos (Active, Churned, At Risk).
3.  **`int_transactions_enriched` (Intermediate):** Cálculos complejos como promedios móviles de 7 días.
4.  **`stg_masked_transactions` (Development):** Versión para desarrolladores con IDs ocultos.
5.  **`fct_transactions` (Analytics):** La tabla de hechos principal para reportabilidad.
6.  **`analytics_transactions` (Analytics):** Vista final pseudonimizada para herramientas de BI.

## 3. Recursos Necesarios para su Funcionamiento

Para que esta tarea no falle en Airflow, requiere los siguientes elementos del proyecto:

### A. Infraestructura (Docker)
*   **Imagen Airflow con dbt:** El contenedor de Airflow debe tener instalado el paquete `dbt-postgres`.
*   **Conectividad:** Acceso a la base de datos `postgres_warehouse` (puerto 5432 interno).

### B. Archivos de Configuración (Volúmenes)
*   **`profiles.yml`:** Ubicado en `/opt/airflow/dbt/`. Contiene las credenciales de conexión al warehouse.
*   **`dbt_project.yml`:** Ubicado en `/opt/airflow/dbt/proyecto_unl/`. Define la estructura del proyecto dbt.
*   **Modelos SQL:** Los archivos `.sql` dentro de la carpeta `models/` que contienen la lógica de transformación.

### C. Datos (Dependencia Upstream)
*   Requiere que la tabla `prod.raw_transactions` haya sido poblada exitosamente por la tarea `publish_with_spark`. Si Spark no inserta datos, dbt no tendrá nada nuevo que transformar.

## 4. Lógica de Ejecución en el Código

```python
dbt_dir = "/opt/airflow/dbt/proyecto_unl"
profiles_dir = "/opt/airflow/dbt"
cmd = ["dbt", "run", "--profiles-dir", profiles_dir, "--target", "prod"]
```

*   **`subprocess.run`:** Ejecuta el comando de forma aislada.
*   **`capture_output=True`:** Captura los logs de dbt para que, en caso de error en un SQL, puedas ver el detalle en los logs de Airflow.
*   **`AirflowFailException`:** Si dbt devuelve un código de error (por ejemplo, una columna inexistente), la tarea marca el DAG como fallido inmediatamente.

---
*Documentación generada para el Taller DataOps UNL.*