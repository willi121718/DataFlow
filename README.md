# DataFlow

DataFlow adalah fondasi Automated Data Processing Platform. WP-01 menyiapkan satu aplikasi FastAPI untuk target v1.0.0 dengan modul API, konfigurasi, dan database. Latihan Mini ETL tersedia di [learning/mini_etl](learning/mini_etl/README.md).

## Stack dan struktur

- Python 3.12.10, FastAPI, Uvicorn, dan Pydantic Settings.
- SQLAlchemy 2.x dengan sesi sinkron, Psycopg 3, PostgreSQL, dan Alembic.
- Pytest, HTTPX, dan Ruff untuk pengembangan.

| Path | Tanggung jawab |
| --- | --- |
| `dataflow/main.py` | Factory FastAPI dan lifecycle engine |
| `dataflow/api.py` | Endpoint dan response error |
| `dataflow/config.py` | Validasi settings dari environment |
| `dataflow/database.py` | Engine, probe database, dan metadata SQLAlchemy |
| `alembic.ini`, `migrations/` | Konfigurasi dan template migrasi Alembic |
| `tests/unit/`, `tests/integration/` | Tes lokal dan tes PostgreSQL aktual |

## Setup lokal

Gunakan Python 3.12.10 x64. Dari root workspace, jalankan perintah berikut di PowerShell. Langkah pertama memakai `.venv` yang sudah ada jika tersedia.

```powershell
if (-not (Test-Path .venv)) { python -m venv .venv }
.\.venv\Scripts\python.exe --version
.\.venv\Scripts\python.exe -m pip install --only-binary=:all: --require-hashes -r requirements.lock
.\.venv\Scripts\python.exe -m pip check
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

`pyproject.toml` memisahkan dependensi runtime dan ekstra `dev`. `requirements.lock` mengunci keduanya beserta dependensi transitif dan hash wheel untuk Windows x64 dengan Python 3.12.10. Gunakan interpreter `.venv` secara langsung pada setiap langkah.

## Environment dan PostgreSQL

| Variabel | Default | Fungsi |
| --- | --- | --- |
| `APP_NAME` | `DataFlow` | Nama di API info dan OpenAPI |
| `APP_VERSION` | `1.0.0` | Versi di API info dan OpenAPI |
| `DATABASE_URL` | Absen | URL `postgresql+psycopg` untuk database khusus DataFlow |

Variabel lingkungan proses didahulukan dari `.env`. Salin template bila diperlukan dan biarkan `DATABASE_URL` tidak aktif selama provisioning belum dijalankan. Aplikasi bisa mulai dengan liveness aktif dan readiness `503`.

Rencana provisioning menunggu persetujuan Project Owner. Buat role login `dataflow_app` tanpa atribut admin dan database `dataflow_dev` miliknya pada PostgreSQL lokal. Batasi akses publik pada database baru. Role tersebut digunakan untuk koneksi aplikasi dan migrasi pengembangan DataFlow. Untuk password, operator memasukkan nilai lewat prompt lokal `psql` dengan `\password` dan dapat mengatur passfile libpq yang dilindungi akses pengguna di `%APPDATA%\postgresql\pgpass.conf`. Simpan password lewat mekanisme lokal itu dan gunakan `DATABASE_URL` seperti template, tanpa password di URL.

Setelah database tersedia, aktifkan `DATABASE_URL` di `.env` dan periksa koneksi serta posisi revisi Alembic. WP-01 menyediakan metadata dan template migrasi dengan nol revisi bisnis.

```powershell
.\.venv\Scripts\python.exe -m alembic heads
.\.venv\Scripts\python.exe -m alembic current
.\.venv\Scripts\python.exe -m pytest -m integration
```

`alembic heads` bisa dijalankan sebelum provisioning. `alembic current` dan tes integrasi perlu URL khusus DataFlow; tes integrasi berstatus skip saat URL belum tersedia.

## Jalankan API

```powershell
.\.venv\Scripts\python.exe -m uvicorn dataflow.main:create_app --factory --host 127.0.0.1 --port 8000
```

| Endpoint | Respons |
| --- | --- |
| `GET /health/live` | `200` dengan `{"status":"alive"}` tanpa probe database |
| `GET /health/ready` | `200` dengan `{"status":"ready"}` setelah `SELECT 1`, atau `503` dengan kode `database_unavailable` |
| `GET /api/v1/info` | `200` dengan `name` dan `version` dari settings |
| `GET /docs` | Swagger UI |
| `GET /openapi.json` | Dokumen OpenAPI |

Kesalahan HTTP memakai format `{"error":{"code":"…","message":"…"}}`. Pesan readiness dan log aplikasi tidak menyertakan URL atau detail exception database.

## Tes dan lint

```powershell
.\.venv\Scripts\python.exe -m pytest -m 'not integration'
.\.venv\Scripts\python.exe -B -m unittest discover -s learning/mini_etl/tests -v
.\.venv\Scripts\python.exe -m ruff check .
.\.venv\Scripts\python.exe -m ruff format --check .
```

Tes unit memakai SQLite in-memory atau pengganti probe untuk menguji sesi dan response tanpa PostgreSQL. Hanya tes integrasi yang memverifikasi PostgreSQL aktual. Ruff memeriksa fondasi aplikasi; Mini ETL yang sudah diterima tetap diverifikasi dengan suite `unittest` terpisah.
