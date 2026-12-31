# Mini ETL — Python Fundamentals

Latihan DataFlow WP-00C ini mengubah CSV penjualan sintetis menjadi data bersih, catatan penolakan, dan laporan pendapatan. Jalankan perintah dari root `DataFlow` dengan Python 3.12.10 di `.venv`.

## Jalankan program dan tes

```powershell
.\.venv\Scripts\python.exe -B -m learning.mini_etl learning/mini_etl/data/sales.csv learning/mini_etl/output
.\.venv\Scripts\python.exe -B -m unittest discover -s learning/mini_etl/tests -v
```

Argumen pertama adalah file CSV sumber, dan argumen kedua adalah folder output. `-B` menghindari pembuatan cache bytecode selama latihan. Program membuat folder output bila diperlukan. Menjalankan ulang perintah mengganti tiga file hasil di folder tersebut. Gunakan folder lain untuk menyimpan hasil dari dataset berbeda.

## Aturan data

- CSV berformat UTF-8, dengan atau tanpa BOM, dan memiliki empat kolom `transaction_id`, `product`, `quantity`, dan `price` masing-masing tepat satu kali. Urutan kolom bebas. Harga memakai titik desimal dan ditulis tanpa notasi ilmiah. `quantity` harus bilangan bulat positif dan `price` harus angka desimal positif yang bernilai hingga.
- Spasi di tepi setiap nilai dihapus. Rangkaian whitespace di tengah nama produk diubah menjadi satu spasi. Huruf besar dan kecil tetap dipertahankan. Program mencatat satu alasan per record gagal, dengan nilai kosong diperiksa sebelum tipe dan nilai numerik.
- Transaksi valid pertama untuk setiap ID masuk ke `clean.csv`. Nilai `total` adalah `quantity × price` dengan `Decimal`. Output uang menampilkan minimal dua digit desimal dan mempertahankan presisi pecahan tambahan tanpa pembulatan ke sen.
- Jika ID sudah diterima dan isi terstandardisasi berbeda, versi baru berstatus `rejected` dengan alasan `transaction_id_conflict`. Pengulangan isi yang pernah lolos validasi field berstatus `duplicate` dengan alasan `duplicate_transaction`. Pengulangan versi konflik merujuk pada kemunculan pertama versi tersebut. Record tidak valid tidak menetapkan isi sebuah ID.
- `rejected.csv` menyimpan baris ditolak dan duplikat dengan status berbeda. `reference_row` menunjuk record yang dirujuk oleh konflik atau duplikasi. `raw_fields` menyimpan nilai sel asli sebagai array JSON dalam urutan kolom sumber, termasuk sel berlebih jika ada.
- `source_row` adalah nomor record CSV dengan header sebagai record `1`. Sel berisi newline tetap milik satu record. Header keliru atau kutipan CSV rusak menghentikan run sebelum penulisan output. Record yang berhasil dibaca tetapi isinya tidak valid dicatat di CSV penolakan.

## Ekspektasi untuk `data/sales.csv`

| Ukuran | Hasil |
| --- | ---: |
| Record masuk | 16 |
| Valid | 5 |
| Ditolak | 10 |
| Duplikat | 1 |
| Pendapatan | `39.95` |

Lima transaksi valid memiliki total `25.00 + 12.30 + 2.25 + 0.10 + 0.30`. Record `4` adalah duplikat record `2` meski penulisan angka berbeda. Record `5` memakai ID yang sama dengan record `2` tetapi kuantitasnya berbeda, sehingga ditolak. `summary.json` menyimpan pendapatan sebagai string desimal agar format dan presisinya tetap utuh. Jumlah valid, ditolak, dan duplikat sama dengan jumlah masuk.

## Konsep Python di kode ini

| Konsep | Contoh yang bisa diikuti |
| --- | --- |
| Variabel dan tipe data | Di `parse_transaction`, `quantity_text` berisi `str` dari CSV, `quantity` berisi `int` siap hitung, dan `price` berisi `Decimal`. Variabel Python ditetapkan dengan `=`. Go memeriksa tipe variabel saat kompilasi. |
| List dan dictionary | `accepted` adalah list yang mempertahankan urutan record. `first_by_id` adalah dictionary dari ID ke nomor record pertama. Dictionary berperan seperti `map` di Go atau `Map` di TypeScript. |
| Kondisi dan perulangan | `for` mengambil satu record pada satu waktu. `if` memilih cabang, dan `continue` pindah ke record berikutnya setelah suatu hasil dicatat. Indentasi menandai blok Python. |
| Fungsi | `def parse_transaction(...)` mengubah satu record menjadi transaksi. `run_pipeline(...)` memanggil fungsi validasi dan perhitungan sebagai bagian dari proses lengkap. |
| Type hints | `row: dict[str, str]` menjelaskan tipe masukan, dan `-> Transaction` menjelaskan nilai kembali. Python tidak otomatis memeriksa hint saat dijalankan. TypeScript memeriksa tipe sebelum kode JavaScript dijalankan. |
| Penanganan exception | `try` menjalankan konversi yang bisa gagal. `except` mengubah kesalahan seperti harga `abc` menjadi alasan penolakan dan proses berlanjut. Di Go, kegagalan seperti ini biasanya diperiksa lewat nilai `error` yang dikembalikan. |
| Modul dan impor | `pipeline.py` berisi logika ETL. `__main__.py` mengimpor `run_pipeline` melalui `.pipeline`. Opsi `-m` memberi tahu Python modul mana yang dijalankan. |
| Dataclass | `@dataclass` membentuk `Transaction` dari field yang dideklarasikan dan menyediakan konstruktor serta perbandingan nilai. `field(compare=False)` mengecualikan nomor record dari pembandingan transaksi. |
| File handling | `Path` menyusun lokasi file. `with ... open(...)` menutup file sesudah blok selesai. `csv.reader` dan `csv.writer` menangani koma, kutip, dan newline di sel. |
| Unit testing | `TransactionTests` memanggil fungsi validasi langsung dan membandingkan hasilnya. `PipelineTests` menjalankan CLI dengan folder sementara serta memeriksa isi file dan kode keluar. |
