# DataFlow

DataFlow adalah Automated Data Processing Platform. WP-04 menambahkan job lokal, scheduler, analytics, export, dan dashboard di atas ingestion dan ETL penjualan. Latihan Mini ETL tersedia di [learning/mini_etl](learning/mini_etl/README.md).

## Stack dan struktur

- Python 3.12.10, FastAPI, Uvicorn, dan Pydantic Settings.
- SQLAlchemy 2.x dengan sesi sinkron, Psycopg 3, PostgreSQL, dan Alembic.
- Pandas dan OpenPyXL untuk workbook, Python Multipart untuk upload, dan HTTPX untuk sumber REST.
- APScheduler untuk jadwal interval lokal dan Streamlit untuk dashboard yang mengakses API melalui HTTPX.
- Pytest dan Ruff untuk pengembangan.

| Path | Tanggung jawab |
| --- | --- |
| `dataflow/main.py` | Factory FastAPI dan lifecycle engine |
| `dataflow/api.py` | Endpoint dan response error |
| `dataflow/config.py` | Validasi settings dari environment |
| `dataflow/database.py` | Engine, probe database, dan metadata SQLAlchemy |
| `dataflow/ingestion/` | Parser sumber, validasi record, persistence, dan endpoint ingestion |
| `dataflow/etl/` | Extraction, transformation, quality, persistence, eksekusi, dan endpoint ETL |
| `dataflow/automation/` | Definisi job, checkpoint stage, retry, dan scheduler lokal |
| `dataflow/analytics/` | Agregasi per hasil ETL dan export in-memory |
| `dashboard/` | Dashboard Streamlit dan klien HTTPX |
| `alembic.ini`, `migrations/` | Konfigurasi dan template migrasi Alembic |
| `tests/unit/`, `tests/integration/` | Tes lokal dan tes PostgreSQL aktual |
| `samples/wp02/` | Dataset sintetis CSV, XLSX, dan JSON |
| `samples/wp03/sales.csv` | Dataset sintetis untuk demo kualitas ETL |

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

Setelah database tersedia, aktifkan `DATABASE_URL` di `.env`, lalu terapkan migrasi ke database development DataFlow. Setelah ingestion dan ETL, revisi `wp04_0001` menambahkan `automation_jobs`, `pipeline_executions`, dan `pipeline_attempts` dengan referensi ke ingestion dan ETL.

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

## ETL dan data quality

ETL membaca record valid dari satu ingestion run berstatus `completed` menurut nomor record sumber. Transformation memakai normalisasi string WP-02 dan mempertahankan identifier, termasuk leading zero. Untuk setiap `transaction_id`, record pertama menjadi canonical. Pengulangan product, quantity, dan price yang sama dengan canonical menjadi `duplicate`. Payload berbeda untuk ID yang sama menjadi `conflict`, termasuk jika payload conflict itu berulang. First-valid-wins berlaku khusus pada DataFlow v1.0.0. Pemilihan canonical mengikuti kebutuhan setiap sistem data. Setiap run dinilai sendiri.

`etl_sales_outcomes` menyimpan satu klasifikasi per record sumber. FK menyambungkan outcome ke execution dan pasangan ingestion ID serta nomor record WP-02. Duplicate dan conflict juga menunjuk nomor canonical dalam execution yang sama. Endpoint record membaca field transaksi dari sumber tervalidasi dan menambahkan `total_amount` dari outcome canonical. Laporan kualitas tersimpan bersama execution.

`total_amount = quantity × price` memakai `Decimal`. Nilai maksimum per record adalah `21474836469978525163.53`. PostgreSQL memeriksa rentang dan skala jumlah tanpa pembulatan. Presisi perhitungan 40 digit mencukupi untuk menjumlahkan batas per record hingga jumlah record maksimum yang dapat direpresentasikan oleh ingestion. Nilai uang dikirim sebagai string desimal.

| Metrik | Perhitungan |
| --- | --- |
| Input validated, processed, duplicates, conflicts | Input tervalidasi sama dengan jumlah tiga klasifikasi. |
| Ingestion rejected dan ingestion total | Rejected WP-02 dihitung terpisah. Total ingestion sama dengan input tervalidasi ditambah rejected. |
| Total quantity dan total revenue | Penjumlahan quantity dan total amount dari record canonical. |
| Unique products dan rentang harga | Produk unik serta harga minimum dan maksimum pada record canonical. |
| Acceptance, duplicate, dan conflict rate | Masing-masing jumlah klasifikasi dibagi input tervalidasi, dikali 100. Persentase ditampilkan dengan dua digit desimal dan pembulatan half-up. |

Ingestion selesai dengan nol record valid menghasilkan execution sukses dengan outcome kosong, total nol, harga minimum/maksimum `null`, dan semua rate `0.00`. Ingestion gagal dan ingestion yang belum selesai ditolak.

Eksekusi sinkron mengambil transaction-level advisory lock per ingestion ID dan versi aturan `sales-v1.0.0`. Partial unique index membatasi satu execution selesai per pasangan itu. Savepoint membatalkan outcome apabila persistence gagal, lalu transaksi luar menyimpan history gagal jika database tersedia. Percobaan berikutnya setelah gagal memakai ID baru. [Dokumentasi advisory lock PostgreSQL](https://www.postgresql.org/docs/current/functions-admin.html#FUNCTIONS-ADVISORY-LOCKS)

| Operasi | Hasil |
| --- | --- |
| `POST /api/v1/etl/runs` | `201` untuk hasil baru dan `200` dengan ID yang sama untuk hasil sukses yang sudah ada. |
| Ingestion hilang atau belum selesai | `404 ingestion_not_found` atau `409 ingestion_not_completed`. |
| Eksekusi bersamaan | `409 etl_in_progress`. |
| Processing atau persistence gagal | `500 etl_processing_failed` dengan `Location` yang menunjuk riwayat gagal. |
| `GET /api/v1/etl/runs` dan `GET /api/v1/etl/runs/{run_id}` | Daftar execution atau detail satu execution. |
| `GET /api/v1/etl/runs/{run_id}/records` dan `/issues` | Record canonical atau klasifikasi duplicate/conflict. |
| `GET /api/v1/etl/runs/{run_id}/quality` | Laporan hasil sukses, atau `409 quality_unavailable` jika laporan belum tersedia. |

Daftar execution, records, dan issues memakai `offset` dan `limit` dengan maksimum 100 item. Contoh berikut memakai [dataset sintetis WP-03](samples/wp03/sales.csv).

```powershell
$ingestion = curl.exe -sS -F "file=@samples/wp03/sales.csv" "http://127.0.0.1:8000/api/v1/ingestions/csv" | ConvertFrom-Json
$base = 'http://127.0.0.1:8000/api/v1/etl/runs'
$result = Invoke-RestMethod -Uri $base -Method Post -ContentType 'application/json' -Body (@{ingestion_id = $ingestion.id} | ConvertTo-Json -Compress)
Invoke-RestMethod ($base + '?limit=25')
Invoke-RestMethod "$base/$($result.id)"
Invoke-RestMethod "$base/$($result.id)/records?limit=25"
Invoke-RestMethod "$base/$($result.id)/issues?limit=25"
Invoke-RestMethod "$base/$($result.id)/quality"
```

Contoh menghasilkan 7 record ingestion, dengan 6 valid dan 1 ditolak. ETL menghasilkan 3 processed, 1 duplicate, dan 2 conflict. Total quantity `6`, revenue `37.40`, dan produk unik `2`. Acceptance rate `50.00%`, duplicate rate `16.67%`, dan conflict rate `33.33%`.

## Automation

`existing_etl` menjalankan ETL dari ingestion selesai. `rest_etl` mengambil dataset dari nama sumber yang diizinkan, kemudian menjalankan ETL. Orchestrator memanggil service Python secara langsung. Job menyimpan ID ingestion atau nama sumber, bukan URL atau credential.

| Operasi | Endpoint |
| --- | --- |
| Membuat dan melihat daftar job | `POST /api/v1/jobs`, `GET /api/v1/jobs` |
| Detail dan pembaruan job | `GET /api/v1/jobs/{job_id}`, `PATCH /api/v1/jobs/{job_id}` |
| Menjalankan dan membaca riwayat job | `POST /api/v1/jobs/{job_id}/run`, `GET /api/v1/jobs/{job_id}/executions` |
| Detail execution dan retry eksplisit | `GET /api/v1/job-executions/{execution_id}`, `POST /api/v1/job-executions/{execution_id}/retry` |

List memakai `offset` dan `limit`. PATCH menerima nama, interval, dan `enabled`. Job disabled tidak dijadwalkan dan masih bisa dipicu manual. Trigger manual menunggu hasil pipeline dan mengembalikan `201` untuk execution baru atau `200` jika melanjutkan execution yang sudah ada. Status terminal pipeline ada pada JSON response. Trigger yang bersamaan mendapat `409 job_in_progress`. Konfigurasi sumber atau interval yang tidak valid mendapat `422`.

Execution dan attempt dimulai pada `running`. Setelah kegagalan sementara, execution masuk `retry_wait` hingga waktu attempt berikutnya. Kondisi terminal memakai `completed` atau `failed`. Default tiga attempt mencakup percobaan awal, dengan delay awal satu detik yang meningkat secara eksponensial hingga batas 30 detik. Timeout, gangguan koneksi tertentu, HTTP `408/429/500/502/503/504` dari sumber, ETL yang sedang berjalan, dan beberapa SQLSTATE sementara dapat dicoba ulang. Dataset, sumber, atau konfigurasi yang tidak valid berhenti sebagai kegagalan permanen.

Checkpoint ingestion dicatat saat ingestion dibuat. ETL yang berhasil ditautkan bersama penyimpanan hasilnya. Retry memanfaatkan ingestion yang sudah selesai. `POST /retry` membuat execution penerus untuk kegagalan sementara, dengan budget baru dan referensi ke execution sebelumnya. Pengulangan permintaan retry yang sama mengembalikan penerus yang sudah dibuat. Keunikan aktif di PostgreSQL dan advisory lock per job mencegah dua trigger menjalankan job yang sama bersamaan.

Setelah interupsi, trigger berikutnya memeriksa checkpoint. ETL yang sudah selesai menutup execution sebagai sukses. Ingestion yang selesai digunakan kembali. Ingestion milik attempt yang masih berstatus processing ditandai gagal, dan attempt dapat diteruskan selama budget masih tersedia. Riwayat sebelumnya tetap dapat dibaca.

### Scheduler lokal

Jalankan scheduler sebagai satu proses terpisah. Startup FastAPI dan unit test tidak memulai scheduler. Definisi enabled dari PostgreSQL dipulihkan pada startup dan diperiksa ulang secara berkala. Proses mengambil advisory lock kepemimpinan sebelum menjadwalkan job.

| Variabel | Default |
| --- | --- |
| `AUTOMATION_SCHEDULER_ENABLED` | `false` |
| `AUTOMATION_MIN_INTERVAL_SECONDS` | `60` |
| `AUTOMATION_SCHEDULER_REFRESH_SECONDS` | `5` |
| `AUTOMATION_MAX_ATTEMPTS` | `3` |
| `AUTOMATION_RETRY_BASE_SECONDS` / `AUTOMATION_RETRY_MAX_SECONDS` | `1` / `30` |

APScheduler memakai UTC, coalescing, satu instance per job, dan grace period 30 detik. Job biasa mulai pada interval berikutnya setelah restart. Riwayat jadwal yang terlewat selama proses mati tidak diputar ulang. Job enabled dengan execution aktif dipulihkan segera. [Referensi AsyncIOScheduler](https://apscheduler.readthedocs.io/en/3.x/modules/schedulers/asyncio.html)

```powershell
$env:AUTOMATION_SCHEDULER_ENABLED = 'true'
.\.venv\Scripts\python.exe -m dataflow.automation.scheduler
```

## Analytics dan export

Setiap permintaan memilih satu ID ETL sukses. Summary memakai metrik kanonis dari ETL dan menampilkan ringkasan ingestion serta ETL. Rata-rata dihitung dari revenue dibagi transaksi kanonis, dibulatkan half-up menjadi dua digit desimal, atau `0.00` untuk dataset kosong. Peringkat produk memakai revenue menurun dengan nama produk sebagai pembanding ketika revenue sama. Kuantitas dan jumlah transaksi dihitung per produk. Timestamp ingestion berfungsi sebagai metadata run.

Di bawah `/api/v1/analytics/{etl_run_id}` tersedia `/summary`, `/products`, `/quality`, dan `/export?format=csv|xlsx`. Export dihasilkan di memori, dengan header `source_record`, `transaction_id`, `product`, `quantity`, `price`, dan `total_amount`. XLSX menyimpan nomor sumber dan kuantitas sebagai angka. Identifier, produk, dan uang adalah sel teks agar nilai desimal dan nol di depan utuh. Field CSV yang berpotensi menjadi formula mendapat awalan apostrof. Untuk mempertahankan nol di depan saat membuka CSV dengan spreadsheet, impor kolom identifier sebagai teks atau pilih XLSX.

## Dashboard dan demo lokal

Jalankan backend FastAPI seperti di atas dan mulai dashboard pada terminal terpisah.

```powershell
$env:DATAFLOW_DASHBOARD_BACKEND_URL = 'http://127.0.0.1:8000'
.\.venv\Scripts\python.exe -m streamlit run dashboard/app.py --server.address 127.0.0.1 --server.port 8501
```

Dashboard memakai HTTPX ke URL backend loopback yang ditetapkan operator. Buka `http://127.0.0.1:8501`.

1. Di **Data Ingestion**, unggah [dataset sintetis WP-03](samples/wp03/sales.csv), lalu pilih **Jalankan ETL** setelah ingestion selesai.
2. Di **Overview**, pilih execution itu. Sampel menghasilkan pendapatan `37.40`, kuantitas `6`, 3 transaksi, 2 produk, dan rata-rata `12.47`. **Data Quality** menampilkan 3 processed, 1 duplicate, 2 conflict, serta 1 ingestion reject.
3. Di **Automation**, buat job ETL dari ingestion yang sama atau pilih nama REST lokal yang telah dikonfigurasi. Jalankan manual, atau aktifkan jadwal dan mulai scheduler. Buka riwayat untuk melihat attempt dan menjalankan retry yang memenuhi syarat.
4. Di **Reports**, periksa record kanonis dan agregasi produk, lalu siapkan serta unduh CSV atau XLSX.

## Tes dan lint

```powershell
.\.venv\Scripts\python.exe -m pytest -q -rs
.\.venv\Scripts\python.exe -m pytest -m integration
.\.venv\Scripts\python.exe -B -m unittest discover -s learning/mini_etl/tests -v
.\.venv\Scripts\python.exe -m ruff check .
.\.venv\Scripts\python.exe -m ruff format --check .
```

Tes unit memakai fixture lokal atau transport HTTPX mock. Tes integrasi memakai PostgreSQL lokal dengan passfile dan schema terisolasi untuk migration dua arah, rollback hasil, retry, dan dua sesi ETL yang bersaing. Ruff memeriksa aplikasi. Suite `unittest` memeriksa Mini ETL secara terpisah.
