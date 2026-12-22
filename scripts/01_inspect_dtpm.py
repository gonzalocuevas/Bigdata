import csv
from pathlib import Path
import zipfile

RAW_DIR = Path("data/raw")
GTFS_FILES = {
    "agency.txt", "calendar.txt", "calendar_dates.txt",
    "routes.txt", "shapes.txt", "stop_times.txt", "stops.txt", "trips.txt",
}

def detect_encoding_and_sample(path: Path):
    # cp1252 va antes que latin-1 para detectar acentos/caracteres típicos de Windows
    for enc in ("utf-8-sig", "cp1252", "latin-1"):
        try:
            with path.open("r", encoding=enc, errors="strict") as f:
                lines = []
                for _ in range(4):
                    line = f.readline()
                    if not line:
                        break
                    lines.append(line.rstrip("\r\n"))
            return enc, lines
        except UnicodeDecodeError:
            continue
    return "no-detectado", []

def detect_delimiter(header_line: str):
    candidates = [";", ",", "|", "\t"]
    counts = {d: header_line.count(d) for d in candidates}
    best = max(counts, key=counts.get)
    return best if counts[best] > 0 else None

def count_lines_fast(path: Path) -> int:
    with path.open("rb") as f:
        return sum(1 for _ in f)

def main():
    if not RAW_DIR.exists():
        print(f"No existe la carpeta: {RAW_DIR.resolve()}")
        return

    files = sorted(p for p in RAW_DIR.rglob("*") if p.is_file())
    if not files:
        print(f"La carpeta {RAW_DIR.resolve()} está vacía.")
        return

    print(f"Total de archivos en data/raw: {len(files)}")

    for p in files:
        size_mb = p.stat().st_size / (1024 * 1024)
        print("\n" + "=" * 72)
        print(f"ARCHIVO: {p.relative_to(RAW_DIR)}  |  {size_mb:.2f} MB")

        suffix = p.suffix.lower()
        if suffix == ".zip":
            try:
                with zipfile.ZipFile(p) as zf:
                    infos = zf.infolist()
                    print(f"  Contenido ZIP ({len(infos)} elementos):")
                    for info in infos[:25]:
                        print(f"    - {info.filename} ({info.file_size / (1024 * 1024):.2f} MB sin comprimir)")
                    if len(infos) > 25:
                        print(f"    ... y {len(infos) - 25} elementos más")
            except zipfile.BadZipFile:
                print("  [Aviso] No se pudo leer como ZIP válido.")
            continue

        if suffix in {".csv", ".txt", ".tsv"}:
            enc, lines = detect_encoding_and_sample(p)
            print(f"  Encoding: {enc}")
            if not lines:
                print("  [Aviso] Archivo vacío o ilegible como texto.")
                continue

            delim = detect_delimiter(lines[0])
            print(f"  Delimitador probable: {repr(delim)}")

            if delim:
                parsed = list(csv.reader(lines, delimiter=delim))
                header = parsed[0]
                row1 = parsed[1] if len(parsed) > 1 else []
                row2 = parsed[2] if len(parsed) > 2 else []
                print(f"  Columnas ({len(header)}):")
                for idx, col in enumerate(header):
                    v1 = row1[idx][:28] + "..." if idx < len(row1) and len(row1[idx]) > 28 else (row1[idx] if idx < len(row1) else "")
                    v2 = row2[idx][:28] + "..." if idx < len(row2) and len(row2[idx]) > 28 else (row2[idx] if idx < len(row2) else "")
                    print(f"    [{idx:02d}] {col}  -->  ej1: {repr(v1)} | ej2: {repr(v2)}")
            else:
                for i, line in enumerate(lines[:3]):
                    print(f"  L{i}: {line[:220]}")

            # Conteo rápido solo para archivos GTFS (evita demorar en CSV enormes de viajes)
            if p.name.lower() in GTFS_FILES:
                total = count_lines_fast(p)
                print(f"  [GTFS] Filas de datos aprox. (sin cabecera): {max(0, total - 1):,}")
        else:
            print("  (Archivo binario/documento — no se inspecciona como tabla)")

if __name__ == "__main__":
    main()