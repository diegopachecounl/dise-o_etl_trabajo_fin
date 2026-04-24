# Análisis Técnico: Tarea `publish_with_spark()`

Este documento describe el funcionamiento de la fase de publicación (PUBLISH) dentro del pipeline ETL.

## 1. Fuente de Datos
La tarea extrae datos de la zona de cuarentena: `audit.raw_transactions`. La lectura se realiza mediante **Spark JDBC**.

## 2. Limpieza y Calidad (Data Cleaning)
Antes de cualquier transformación, se aplican filtros de integridad:
- **Nulos:** Se eliminan registros con `user_id` NULL.
- **Consistencia:** Solo se permiten transacciones con estado `COMPLETED` y montos (`amount`) mayores a cero.
- **Deduplicación:**
    - Interna: `dropDuplicates` sobre la clave primaria.
    - Externa: Se realiza un **Left-Anti Join** contra la tabla destino en `prod` para evitar re-insertar transacciones ya existentes (idempotencia).

## 3. Transformaciones y Enriquecimiento
- **Metadata:** Se inyectan las columnas `data_quality_score` (1.0) y `processed_at` (timestamp actual).
- **Seguridad (PII Masking):** Se aplican reglas de enmascaramiento dinámicas cargadas desde `masking_rules.json`. Esto protege datos sensibles antes de que sean visibles para analistas de negocio.

## 4. Persistencia
Los datos resultantes se insertan en la tabla **`prod.raw_transactions`** utilizando el modo `append`.

## 5. Arquitectura y Robustez
- **Aislamiento de Cómputo:** El uso de Spark permite manejar volúmenes de datos que superarían la capacidad de un proceso Python simple en Airflow.
- **Gatekeeper:** La tarea solo se ejecuta si la validación previa de Great Expectations (`audit_with_gx`) es exitosa.
- **Métricas:** La tarea reporta:
    - `records_published`: Cuántos datos nuevos llegaron a producción.
    - `records_filtered`: Cuántos registros fueron descartados por reglas de limpieza.
    - `duplicate_records`: Cuántos registros ya existían en producción.

---
*Generado por Gemini Code Assist - 2026*