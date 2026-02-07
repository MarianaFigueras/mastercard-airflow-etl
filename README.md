\# 📊 Mastercard ETL Pipeline — Apache Airflow + Python



Pipeline ETL automatizado para procesar liquidaciones de Mastercard en formato PDF, transformar la información financiera y generar archivos .xlsx listos para análisis contable y carga en SAP.



El proceso está orquestado con \*\*Apache Airflow\*\*, ejecutándose de forma reproducible y auditable en contenedores Docker.



> ⚠️ \*\*Nota sobre los datos\*\*  

>  

> Los archivos PDF y Excel incluidos en este repositorio contienen \*\*datos ficticios / anonimizados\*\*, creados exclusivamente para demostrar la arquitectura y el funcionamiento del pipeline.  

> No contienen información real de empresas ni operaciones comerciales.



---



\## 🧩 Arquitectura general



\*\*Extract → Transform → Load (ETL)\*\*



\### Extract

\- Lectura de PDFs de liquidaciones Mastercard

\- Extracción de texto completo con `pdfplumber`

\- Identificación de establecimiento y bloque de desglose

\- Conversión del desglose a estructura tabular



\### Transform

\- Normalización de importes (base numérica)

\- Enriquecimiento con dimensiones de locales

\- Cálculo de costos comerciales, financieros, impuestos y retenciones

\- Generación de hojas analíticas intermedias



\### Load

\- Construcción de asientos contables

\- Asignación de cuentas contables y dimensiones SAP

\- Generación final del archivo Excel consolidado



---



\## 🗂️ Estructura del proyecto



mastercard-airflow-etl/

│

├── dag\_master\_etl.py

├── master\_project/

│ ├── master\_etl.py

│ ├── LIQUIDACIONES\_MASTER/

│ │ └── \*.pdf

│ ├── locales.xlsx

│ ├── cuentas.xlsx

│ ├── neto-bruto.xlsx

│

└── README.md



📌 El archivo Excel de salida es generado por el pipeline y \*\*no se versiona en el repositorio\*\*.



---



\## ⚙️ Tecnologías utilizadas



\- \*\*Python 3.12\*\*

\- \*\*Apache Airflow 3.x\*\*

\- \*\*Docker / Docker Compose\*\*

\- \*\*pdfplumber\*\*

\- \*\*pandas\*\*

\- \*\*openpyxl\*\*

\- \*\*logging\*\*



---



\## ▶️ Ejecución del pipeline



Este proyecto está diseñado para ejecutarse dentro de un entorno \*\*Apache Airflow\*\* basado en Docker.



\### Requisitos

\- Docker Desktop

\- Docker Compose

\- Apache Airflow 3.x (via Docker)



\### Pasos generales

1\. Copiar el archivo `dag\_master\_etl.py` a la carpeta `dags/` de un entorno Airflow activo.

2\. Copiar la carpeta `master\_project/` dentro de `dags/`.

3\. Levantar el stack de Airflow con Docker Compose.

4\. Acceder a la UI de Airflow:

http://localhost:8080

5\. Ejecutar el DAG \*\*`master\_etl`\*\* desde la interfaz.



El pipeline se ejecuta siguiendo el flujo:



extract → transform → load



---



\## 📥 Inputs del pipeline



| Input                        | Descripción                                  |

| ---------------------------- | -------------------------------------------- |

| `LIQUIDACIONES\_MASTER/\*.pdf` | Liquidaciones Mastercard (PDFs de ejemplo)   |

| `locales.xlsx`               | Dimensión de locales                         |

| `cuentas.xlsx`               | Plan de cuentas contables                    |

| `neto-bruto.xlsx`            | Totales neto / bruto para control contable   |



📌 Los archivos pueden actualizarse periódicamente sin necesidad de modificar el código.



---



\## 📤 Output generado



\- \*\*`desglose\_descuentos\_MASTER.xlsx`\*\*  

&nbsp; Archivo Excel consolidado con:

&nbsp; - Desglose de descuentos

&nbsp; - Costos e impuestos por local

&nbsp; - Base numérica normalizada

&nbsp; - Asientos contables listos para carga en SAP



---



\## 📊 Logging y control del proceso



\- Logs visibles desde la UI de Airflow

\- Cantidad de PDFs procesados

\- PDFs saltados por validaciones

\- Filas generadas por archivo

\- Resumen final del proceso

\- Validación Debe / Haber en asientos contables



---



\## 🧠 Decisiones de diseño



\- Separación clara entre lógica ETL (`master\_etl.py`) y orquestación (Airflow DAG)

\- Código modular y reutilizable

\- Control explícito de errores y validaciones intermedias

\- Logging consistente para ejecución local y en Airflow

\- Pipeline preparado para ejecución periódica (mensual)



---



\## 🚀 Posibles mejoras futuras



\- Parametrización por período (`execution\_date`)

\- Persistencia en base de datos

\- Validaciones adicionales de calidad de datos

\- Notificaciones automáticas (Slack / Email)

\- Tests unitarios para funciones clave



---



\## 👩‍💻 Autora



\*\*Mariana Figueras\*\*  

Data Engineering \& Automation  

Python · SQL · Airflow · SAP



