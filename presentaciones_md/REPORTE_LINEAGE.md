# Análisis Detallado: Tarea `record_lineage()`

La tarea `record_lineage` dentro del archivo `dag_maestro_etl.py` es el componente encargado de la **trazabilidad operacional** del pipeline. Su objetivo primordial es registrar metadatos que describan el flujo de información, permitiendo responder a preguntas como: *"¿De dónde vino este dato?"* y *"¿Qué transformaciones sufrió?"*.

## 1. ¿De qué se encarga exactamente?

Técnicamente, esta tarea mapea un **Grafo Dirigido Acíclico (DAG) de datos** dentro de una tabla de base de datos. Realiza las siguientes acciones:

1.  **Generación de Identificador Único:** Crea un `execution_id` corto (usando `uuid4`) para agrupar todos los registros de la corrida actual.
2.  **Definición de Nodos (Entidades):** Registra los puntos de paso de los datos, incluyendo la fuente externa (API), tablas físicas de base de datos (`audit.raw_transactions`, `prod.raw_transactions`) y modelos lógicos de dbt (`dim_users`, `fct_transactions`).
3.  **Definición de Aristas (Relaciones):** Documenta las conexiones entre nodos y la lógica de transformación aplicada (ej. "Extracción con paginación" o "Spark: filtro COMPLETED").
4.  **Persistencia:** Inserta esta estructura en la tabla `audit.data_lineage` del Data Warehouse.

## 2. Requerimientos de Entrada

La tarea está definida para recibir los resultados de las fases previas, aunque su ejecución es resiliente:

*   **Argumentos de función:** Recibe `audit_result`, `publish_result` y `dbt_result`. Estos contienen métricas de éxito y conteo de registros de las tareas anteriores.
*   **Contexto de Infraestructura:** 
    *   Requiere una conexión activa a PostgreSQL (`DB_URI`).
    *   Depende de la existencia previa de la tabla `audit.data_lineage` (creada usualmente por los scripts de inicialización de la base de datos).
*   **Regla de Disparo (`trigger_rule='all_done'`):** Este es un requerimiento crítico. Significa que la tarea se ejecutará **siempre**, independientemente de si las tareas anteriores fallaron o tuvieron éxito. Esto garantiza que el linaje registre el estado del flujo incluso en situaciones de error.

## 3. Producto que Entrega

El resultado de la tarea se manifiesta en dos formas:

### A. Producto Persistente (Base de Datos)
Genera múltiples registros en `audit.data_lineage` clasificados por `lineage_type`:

| Tipo | Información Almacenada |
| :--- | :--- |
| **Node** | Nombre del nodo, tipo (source/table/model), esquema, tabla y descripción técnica. |
| **Edge** | ID de origen, ID de destino y la descripción de la transformación realizada. |

### B. Valor de Retorno (Airflow XCom)
Retorna un diccionario con el ID de ejecución:
```python
{'execution_id': '4a2b1c3d'}
```
Este ID permite a los auditores o ingenieros de datos filtrar todas las entradas de linaje correspondientes a una ejecución específica del DAG en Airflow.

## 4. Importancia en el Patrón WAP

En el marco de **Write-Audit-Publish**, el linaje es el "libro de actas". Mientras que la fase de *Audit* asegura la calidad, `record_lineage` asegura la **transparencia**. 

Es vital para:
*   **Depuración (Debugging):** Identificar rápidamente en qué paso se detuvo el dato.
*   **Cumplimiento (Compliance):** Satisfacer requerimientos de regulaciones como GDPR o LDPD, demostrando que se tiene control sobre los datos personales (PII).
*   **Análisis de Impacto:** Entender qué reportes de BI se verían afectados si una fuente de datos (la API) cambia su estructura.

---
*Documentación técnica generada por Gemini Code Assist - 2026*