# WP-02 Data Ingestion & Validation

DataFlow menerima upload CSV/XLSX atau nama sumber HTTP yang sudah dikonfigurasi operator. Adapter menghasilkan record bernomor. Validator memeriksa kontrak transaksi. Layanan ingestion menyimpan metadata, hasil, dan status pada PostgreSQL. Endpoint baca memakai pagination dengan urutan stabil.

1. Tambah tiga dependensi runtime dan kunci versi transitif sambil mempertahankan pin WP-01. Tambah tes kontrak OpenAPI dan perilaku sumber sebelum implementasi.
2. Pisahkan parser sumber, kontrak Pydantic, model SQLAlchemy, transaksi, dan route. Pertahankan nilai desimal dari sumber, simpan nomor record asli, dan pertahankan transaksi valid berulang.
3. Jalankan upgrade dan downgrade Alembic serta tes persistence di schema sementara dengan rollback transaksi luar. Terapkan upgrade pada `dataflow_dev` saja. Jalankan regresi, smoke test HTTP, Ruff, dan pip check.

Parser CSV dan Excel memakai header empat kolom. REST menerima array objek dari URL IPv4 literal yang dipilih operator, dengan HTTPS untuk IP publik dan loopback HTTP yang memerlukan opt-in. CSV/Excel dibatasi sebelum parser membaca seluruh file. XLSX diberi batas ZIP terpisah. Kegagalan fatal menyimpan run dengan total tidak diketahui. Transaksi persistence menyimpan hasil valid dan ditolak bersama status selesai, atau me-rollback semuanya dan mencatat kegagalan dalam transaksi berikutnya.
