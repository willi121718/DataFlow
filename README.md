# DataFlow

DataFlow adalah Automated Data Processing Platform. WP-02 menambahkan ingestion data penjualan ke aplikasi FastAPI untuk target v1.0.0. Latihan Mini ETL tersedia di [learning/mini_etl](learning/mini_etl/README.md).

## Stack dan struktur

- Python 3.12.10, FastAPI, Uvicorn, dan Pydantic Settings.
- SQLAlchemy 2.x dengan sesi sinkron, Psycopg 3, PostgreSQL, dan Alembic.
- Pandas dan OpenPyXL untuk workbook, Python Multipart untuk upload, dan HTTPX untuk sumber REST.
- Pytest dan Ruff untuk pengembangan.

| Path | Tanggung jawab |
| --- | --- |
| `dataflow/main.py` | Factory FastAPI dan lifecycle engine |
| `dataflow/api.py` | Endpoint dan response error |
| `dataflow/config.py` | Validasi settings dari environment |
| `dataflow/database.py` | Engine, probe database, dan metadata SQLAlchemy |
| `dataflow/ingestion/` | Parser sumber, validasi record, persistence, dan endpoint ingestion |
| `alembic.ini`, `migrations/` | Konfigurasi dan template migrasi Alembic |
| `tests/unit/`, `tests/integration/` | Tes lokal dan tes PostgreSQL aktual |
| `samples/wp02/` | Dataset sintetis CSV, XLSX, dan JSON |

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

Gunakan database lokal `dataflow_dev` dan role login `dataflow_app` sebagai pemilik tanpa atribut admin. Provisioning baru memerlukan persetujuan Project Owner. Batasi akses publik pada database baru. Gunakan passfile libpq lokal yang dilindungi akses pengguna di `%APPDATA%\postgresql\pgpass.conf`, dan atur `DATABASE_URL` seperti template tanpa password di URL.

Setelah database tersedia, aktifkan `DATABASE_URL` di `.env`, lalu terapkan revisi `wp02_0001` ke database development DataFlow. Revisi ini membuat tabel dataset, ingestion run, record valid, dan record ditolak.

```powershell
.\.venv\Scripts\python.exe -m alembic heads
.\.venv\Scripts\python.exe -m alembic upgrade head
.\.venv\Scripts\python.exe -m alembic current
```

Tes integrasi membuat schema PostgreSQL unik, membatasi search path ke schema itu, dan me-rollback transaksi luar saat tes selesai. Tes upgrade dan downgrade berjalan di schema sementara tersebut.

## Jalankan API

```powershell
.\.venv\Scripts\python.exe -m uvicorn dataflow.main:create_app --factory --host 127.0.0.1 --port 8000 --no-access-log
```

| Endpoint | Respons |
| --- | --- |
| `GET /health/live` | `200` dengan `{"status":"alive"}` tanpa probe database |
| `GET /health/ready` | `200` dengan `{"status":"ready"}` setelah `SELECT 1`, atau `503` dengan kode `database_unavailable` |
| `GET /api/v1/info` | `200` dengan `name` dan `version` dari settings |
| `GET /docs` | Swagger UI |
| `GET /openapi.json` | Dokumen OpenAPI |

Kesalahan HTTP memakai format `{"error":{"code":"…","message":"…"}}`. Pesan readiness dan log aplikasi tidak menyertakan URL atau detail exception database.

## Ingestion transaksi penjualan

Adapter membentuk record dengan nomor sumber. Validator memisahkan hasil valid dan ditolak. Run dicatat sebelum parsing, lalu record dan status selesai disimpan bersama dalam satu transaksi. Kegagalan persistence me-rollback hasil dan mencatat status gagal di transaksi berikutnya jika database masih bisa dijangkau.

| Kolom | Kontrak |
| --- | --- |
| `transaction_id` | Teks wajib sepanjang 1–128 karakter. Gunakan sel atau nilai string untuk menjaga leading zero. |
| `product` | Teks wajib sepanjang 1–256 karakter. |
| `quantity` | Bilangan bulat positif hingga `2147483647`. Nilai numerik pecahan ditolak. |
| `price` | `Decimal` positif hingga `9999999999.99`, dengan maksimal dua digit pecahan signifikan. |

Whitespace di tepi teks dihapus dan rangkaian whitespace disatukan. Harga dibaca sebagai teks atau desimal eksak. PostgreSQL menyimpan `NUMERIC` dengan constraint rentang dan skala agar input berlebih ditolak sebelum terjadi pembulatan. Nilai seperti `0.100` yang persis sama dengan `0.10` diterima. Nilai hilang, tipe salah, dan angka non-finite ditolak. Record valid berulang tetap disimpan.

- **CSV** menerima UTF-8 dan UTF-8 BOM. Header berisi empat nama kolom, dengan urutan bebas. Nomor sumber adalah nomor record CSV, mulai dari `2` setelah header.
- **XLSX** memakai worksheet pertama, dengan header pada baris `1`. Pandas membuka workbook melalui OpenPyXL dalam mode baca. Parser memakai representasi desimal XML untuk sel numerik pada `quantity` dan `price`. Formula dan sel error ditolak pada tingkat record. Macro, link workbook eksternal, dan deklarasi XML berbahaya ditolak.
- **REST** menerima JSON array dari sumber bernama yang dikonfigurasi operator. Pengguna mengirim nama sumber, dan nomor record mengikuti indeks array mulai dari `1`. Respons harus HTTP `200`. URL dibatasi ke IPv4 literal publik via HTTPS, dengan opt-in terpisah untuk loopback. Fetcher mematikan proxy environment dan redirect, serta menolak IP internal, metadata, multicast, dan URL berisi userinfo atau query.

Run `completed` dapat berisi record ditolak. Jumlah masuk selalu sama dengan jumlah valid ditambah ditolak. Run gagal memiliki `total_records: null`, kode dan pesan yang tetap, serta jumlah tersimpan nol. CSV atau Excel dengan header salah, JSON rusak, dan dataset kosong menyebabkan kegagalan dataset. Endpoint error per record mengembalikan nomor sumber, salinan payload yang aman diserialisasi, kode, dan detail validasi.

### Batas dan konfigurasi sumber

| Pengaturan environment | Default |
| --- | --- |
| `INGESTION_MAX_UPLOAD_BYTES` | 10 MiB per file, dengan maksimum overhead multipart 64 KiB |
| `INGESTION_MAX_RECORDS` | 10.000 record |
| `INGESTION_EXCEL_MAX_EXPANDED_BYTES` | 40 MiB total isi ZIP, maksimum 1.024 bagian |
| `INGESTION_MAX_RESPONSE_BYTES` | 10 MiB untuk JSON tanpa kompresi |
| `INGESTION_API_TIMEOUT_SECONDS` | 10 detik untuk fetch REST |
| `INGESTION_API_SOURCES` | Peta JSON kosong dari nama ke URL |
| `INGESTION_ALLOW_LOOPBACK_SOURCES` | `false` |

Upload dibatasi selama pembacaan body sebelum parsing multipart, lalu ukuran file diperiksa sebelum parsing dataset. Batas ukuran ZIP diperiksa sebelum workbook dibuka. Filename tidak dipakai sebagai path penyimpanan.

Untuk demo REST, jalankan server sumber lokal di terminal terpisah.

```powershell
.\.venv\Scripts\python.exe -m http.server 9000 --bind 127.0.0.1 --directory samples/wp02
```

Aktifkan dua konfigurasi sumber lokal yang dikomentari di `.env.example` pada `.env`, lalu mulai ulang DataFlow. Jalankan contoh berikut dari root workspace. Gunakan `id` dari hasil POST untuk permintaan detail.

```powershell
$base = 'http://127.0.0.1:8000/api/v1/ingestions'
curl.exe -F "file=@samples/wp02/sales.csv" "$base/csv"
curl.exe -F "file=@samples/wp02/sales.xlsx" "$base/excel"
$run = Invoke-RestMethod -Uri "$base/api" -Method Post -ContentType 'application/json' -Body (@{source = 'sales_local'} | ConvertTo-Json -Compress)
Invoke-RestMethod ($base + '?offset=0&limit=25')
Invoke-RestMethod "$base/$($run.id)"
Invoke-RestMethod "$base/$($run.id)/records?limit=25"
Invoke-RestMethod "$base/$($run.id)/errors?limit=25"
```

POST sukses mengembalikan `201`. Permintaan atau dataset yang keliru mengembalikan `400`, `404`, `415`, atau `422` sesuai kegagalan, batas ukuran atau jumlah mengembalikan `413`, dan kegagalan sumber HTTP mengembalikan `502` atau `504`. Kegagalan persistence mengembalikan `500` jika riwayat gagal berhasil dicatat. Error sebelum run dibuat memakai envelope HTTP umum. Daftar run, record, dan error memakai `offset` dan `limit`, dengan maksimum `100` item per halaman. [OpenAPI lokal](http://127.0.0.1:8000/docs)

## Tes dan lint

```powershell
.\.venv\Scripts\python.exe -m pytest -q -rs
.\.venv\Scripts\python.exe -m pytest -m integration
.\.venv\Scripts\python.exe -B -m unittest discover -s learning/mini_etl/tests -v
.\.venv\Scripts\python.exe -m ruff check .
.\.venv\Scripts\python.exe -m ruff format --check .
```

Tes unit memakai fixture lokal atau transport HTTPX mock. Tes integrasi memakai PostgreSQL lokal dengan passfile, termasuk rollback persistence dan migrasi dua arah di schema terisolasi. Ruff memeriksa aplikasi. Suite `unittest` memeriksa Mini ETL secara terpisah.
