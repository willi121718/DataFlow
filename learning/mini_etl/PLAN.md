# Rencana implementasi Mini ETL

Tujuan latihan ini adalah mengikuti satu transaksi dari CSV mentah sampai hasil validasi, nilai transaksi, dan ringkasan pendapatan. Seluruh latihan berada di `learning/mini_etl` dan memakai Python 3.12.10 dari `.venv` dengan pustaka standar.

## Desain

ETL membaca satu CSV UTF-8 dengan empat kolom wajib. `pipeline.py` memvalidasi data dan menulis hasil. `__main__.py` menerima path dari command line. Pemisahan ini memungkinkan validasi diuji langsung dan alur lengkap dijalankan dari terminal. Dataset latihan cukup kecil untuk diproses di memori, sehingga aturan duplikasi dan konflik dapat dibaca dalam satu alur.

Satu ID dapat menghasilkan paling banyak satu transaksi valid. Versi valid pertama diterima. Versi valid dengan isi baru untuk ID yang sama ditolak sebagai konflik. Pengulangan versi yang sudah terlihat dicatat sebagai duplikat, termasuk pengulangan versi yang sebelumnya konflik. Data yang gagal validasi tidak menetapkan isi untuk sebuah ID. `Decimal` menjaga nilai uang, dan nomor record sumber menghubungkan setiap hasil ke CSV masukan.

## Langkah dan verifikasi

1. Siapkan `data/sales.csv` dan tes `unittest` untuk validasi, konflik, duplikasi, serta hasil contoh. Jalankan tes hasil contoh sebelum membuat program dan pastikan tes gagal karena entry point belum tersedia.
2. Implementasikan `parse_transaction(row, source_row)` dan `run_pipeline(input_path, output_dir)` di `pipeline.py`. Tambahkan entry point yang memanggil pipeline, lalu jalankan seluruh tes dengan `.venv\Scripts\python.exe -B -m unittest discover -s learning/mini_etl/tests -v`.
3. Tulis README latihan, jalankan dataset contoh, dan cocokkan CSV serta laporan dengan ekspektasi. Verifikasi bahwa 16 record menghasilkan 5 valid, 10 ditolak, 1 duplikat, dan pendapatan `39.95`.

Tes juga menguji header keliru, record CSV berisi beberapa baris, pengulangan konflik, angka dengan presisi tinggi, dan upaya menimpa file input.
