# BankLedger Reconciliation & Ingestion Pipeline

Pipeline ETL batch con **Polars** + **MySQL** y servicio backend en **FastAPI** para ingesta idempotente, cuarentena de datos inválidos y conciliación de transacciones contra un libro mayor (`internal_ledger`).

## 1. Crear y activar el entorno virtual (`venv`)

En **PowerShell** (Windows), dentro de la carpeta del proyecto:

```powershell
python -m venv venv
.\venv\Scripts\activate

Si usas Git Bash:
python -m venv venv
source venv/Scripts/activate

Instalar dependencias
pip install -r requirements.txt

configurar .env
MYSQL_HOST=localhost
MYSQL_PORT=3306
MYSQL_USER=root
MYSQL_PASSWORD=TU_PASSWORD_MYSQL
MYSQL_DATABASE=bankledger

Inicializar base de datos, generar datos y correr el ETL
(con venv ya activo y mysql encendido)
python -m src.init_db
python -m src.generate_data
python -m src.etl.pipeline

Iniciar el servidor
(venv ya activo)
uvicorn src.api.main:app --reload

El servidor quedará corriendo en http://127.0.0.1:8000 y la documentación interactiva (Swagger UI) en: [http://127.0.0.1:8000/docs](http://127.0.0.1:8000/docs)

Para detener el servidor en la terminal, presiona Ctrl + C.

## Estructura del Proyecto

```text
bankledger-reconciliation/
├── data/
│   └── raw/                  # Archivos CSV de entrada (ignorados en Git)
├── sql/
│   └── 01_schema.sql         # Esquema de base de datos y tablas en MySQL
├── src/
│   ├── api/
│   │   ├── main.py           # Endpoints de FastAPI
│   │   └── schemas.py        # Modelos Pydantic de entrada/salida
│   ├── etl/
│   │   └── pipeline.py       # Ingesta, validación con Polars y conciliación
│   ├── db.py                 # Carga de .env y conexión a MySQL
│   ├── generate_data.py      # Generador de datos sintéticos (50k+ filas con errores)
│   └── init_db.py            # Inicializador de base de datos y tablas
├── .env.example              # Plantilla de variables de entorno
├── .gitignore
├── requirements.txt
└── README.md