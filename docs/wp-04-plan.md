# WP-04 Automation & Analytics

Job menyimpan konfigurasi pipeline di PostgreSQL. Execution menyimpan checkpoint ingestion dan ETL, sedangkan attempt mencatat hasil setiap percobaan. Advisory lock per job dan indeks unik execution aktif membatasi eksekusi bersamaan. Scheduler lokal memulihkan job enabled dari tabel dan memakai advisory lock terpisah untuk kepemimpinan.

1. Uji kontrak OpenAPI sebelum menambah route. Kunci APScheduler dan Streamlit tanpa mengubah pin lama yang masih kompatibel.
2. Implementasikan orchestration dengan service ingestion dan ETL yang sudah ada. Simpan tautan ingestion saat run dibuat, simpan tautan ETL ketika hasilnya dicatat, dan retry hanya untuk kegagalan yang dikenal sementara.
3. Tambahkan agregat PostgreSQL dan export in-memory per ETL sukses. Tambahkan dashboard Streamlit yang memakai HTTPX ke backend loopback.
4. Uji rollback, upgrade, downgrade, dan persaingan transaksi di schema PostgreSQL terisolasi. Lakukan smoke test scheduler dan dashboard, lalu jalankan regresi, lint, format check, dan pip check.
