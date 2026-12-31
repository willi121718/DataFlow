# WP-01 Project Foundation

DataFlow v1.0.0 memakai satu aplikasi FastAPI. `main.py` merakit aplikasi dan mengelola engine saat lifespan. `api.py` memuat tiga endpoint, `config.py` membaca environment, dan `database.py` memuat engine, session probe, serta metadata untuk Alembic.

Factory `create_app()` memungkinkan pengujian dengan konfigurasi yang eksplisit. Engine dibuat saat startup tanpa membuka koneksi. Readiness membuka sesi sinkron selama `SELECT 1`. Jika URL belum tersedia atau query gagal, readiness mengembalikan 503. Liveness tidak memanggil database. Pendekatan ini memungkinkan satu fondasi diuji sebelum database diprovisikan. Klien menerima kode dan pesan error tetap, sementara log kegagalan database tidak memuat objek exception atau URL.

1. Deklarasikan dependensi runtime dan dev di `pyproject.toml`, lalu kunci resolusi pip untuk Python 3.12.10 dan Windows x64 di `requirements.lock`.
2. Tulis tes untuk factory, konfigurasi, endpoint, lifecycle sesi dan engine, serta pembacaan konfigurasi Alembic. Jalankan tes endpoint sebelum membuat package aplikasi.
3. Implementasikan modul, template environment, dan infrastruktur migrasi. Verifikasi tes unit, Swagger dan OpenAPI, Ruff, dan regresi Mini ETL.
4. Setelah Project Owner menyetujui provisioning, verifikasi role dan database khusus DataFlow dengan tes integrasi serta `alembic current` pada PostgreSQL aktual. Migrasi bisnis berada di luar WP-01.

Kasus yang dicakup meliputi URL salah driver, URL belum diatur, database gagal dijangkau, penutupan sesi ketika query gagal, serialisasi error tanpa credential, dan pengujian integrasi yang melewati database apabila provisioning belum tersedia.
