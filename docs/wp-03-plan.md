# WP-03 ETL & Data Quality Engine

ETL mengambil record yang telah divalidasi dari satu ingestion run berstatus selesai. Extraction mengurutkan record menurut nomor sumber. Transformation memilih canonical pertama per ID, menghitung total dengan Decimal, dan memberi satu klasifikasi per record. Quality menghitung profil dan memeriksa rekonsiliasi. Persistence merekam hasil dan riwayat di tabel ETL.

1. Mulai dengan tes kontrak OpenAPI dan unit transformation. Pertahankan aturan normalisasi dan presisi WP-02.
2. Tambahkan lineage ke ingestion dan record valid, partial unique index untuk hasil sukses per ingestion dan versi aturan, serta advisory lock nonblocking per pasangan kunci. Gunakan savepoint untuk memisahkan hasil dari riwayat kegagalan.
3. Uji migrasi, referensi sumber, rollback, retry, serta dua sesi yang bersaing di schema PostgreSQL sementara. Setelah lolos, jalankan upgrade ke database development.
4. Jalankan regresi, smoke test HTTP, Ruff, dan pip check. Dokumentasikan contoh data, hasil aktual, serta kebijakan dan formula ETL.
