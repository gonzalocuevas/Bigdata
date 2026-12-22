import csv
import gzip
from pathlib import Path

RAW_DIR = Path("data/raw")

def fix_mojibake(text: str) -> str:
    try:
        return text.encode("latin-1").decode("utf-8")
    except (UnicodeEncodeError, UnicodeDecodeError):
        return text

def parse_structure_txt(path: Path):
    rows = []
    with path.open("r", encoding="utf-8-sig", errors="replace", newline="") as f:
        reader = csv.reader(f, delimiter="\t")
        next(reader, None)  # cabecera
        for r in reader:
            if not r or not r[0].strip():
                continue
            campo = r[0].strip()
            formato = r[1].strip() if len(r) > 1 else ""
            desc = fix_mojibake(r[2].strip()) if len(r) > 2 else ""
            rows.append((campo, formato, desc))
    return rows

def read_first_lines_gz(path: Path, n: int = 4):
    for enc in ("utf-8-sig", "cp1252", "latin-1"):
        try:
            with gzip.open(path, "rt", encoding=enc, errors="strict", newline="") as f:
                lines = []
                for _ in range(n):
                    line = f.readline()
                    if not line:
                        break
                    lines.append(line.rstrip("\r\n"))
            return enc, lines
        except UnicodeDecodeError:
            continue
    return "no-detectado", []

def detect_delimiter(header_line: str):
    candidates = ["|", ";", ",", "\t"]
    counts = {d: header_line.count(d) for d in candidates}
    best = max(counts, key=counts.get)
    return best if counts[best] > 0 else None

def inspect_window(label: str, folder_hint: str, prefer_name: str):
    matches = sorted(
        p for p in RAW_DIR.rglob("*.viajes.csv.gz")
        if folder_hint in str(p)
    )
    if not matches:
        print(f"\n[Aviso] No se encontraron archivos para {label}")
        return []

    total_mb = sum(p.stat().st_size for p in matches) / (1024 * 1024)
    sample = next((p for p in matches if prefer_name in p.name), matches[0])
    enc, lines = read_first_lines_gz(sample, n=4)
    delim = detect_delimiter(lines[0]) if lines else None

    print("\n" + "=" * 72)
    print(f"VENTANA {label}: {len(matches)} archivos | Total gz: {total_mb:.2f} MB")
    print(f"Muestra: {sample.relative_to(RAW_DIR)} | Encoding: {enc} | Delim: {repr(delim)}")

    if not lines or not delim:
        print("  [Aviso] No se pudo parsear cabecera.")
        return []

    parsed = list(csv.reader(lines, delimiter=delim))
    header = parsed[0]
    row1 = parsed[1] if len(parsed) > 1 else []
    row2 = parsed[2] if len(parsed) > 2 else []

    print(f"Columnas reales ({len(header)}):")
    for i, col in enumerate(header):
        v1 = row1[i] if i < len(row1) else ""
        v2 = row2[i] if i < len(row2) else ""
        if len(v1) > 30:
            v1 = v1[:30] + "..."
        if len(v2) > 30:
            v2 = v2[:30] + "..."
        print(f"  [{i:02d}] {col}  -->  ej1: {repr(v1)} | ej2: {repr(v2)}")
    return header

def main():
    p25 = RAW_DIR / "Estructura de Tabla de Viajes (2025).txt"
    p26 = RAW_DIR / "Estructura de Tabla de Viajes (2026).txt"

    s25 = parse_structure_txt(p25) if p25.exists() else []
    s26 = parse_structure_txt(p26) if p26.exists() else []

    d25 = {c: (fmt, desc) for c, fmt, desc in s25}
    d26 = {c: (fmt, desc) for c, fmt, desc in s26}

    print("=" * 72)
    print("COMPARACION DE ESQUEMA (.txt): 2025 vs 2026")
    print(f"Campos 2025: {len(s25)} | Campos 2026: {len(s26)}")
    only_25 = [c for c in d25 if c not in d26]
    only_26 = [c for c in d26 if c not in d25]
    diff_fmt = [(c, d25[c][0], d26[c][0]) for c in d25 if c in d26 and d25[c][0] != d26[c][0]]
    print(f"Solo en 2025: {only_25}")
    print(f"Solo en 2026: {only_26}")
    print(f"Formato distinto: {diff_fmt}")

    print("\n--- Campos en Estructura (2026) ---")
    for c, fmt, desc in s26:
        print(f"  {c} ({fmt}): {desc}")

    h25 = inspect_window("2025-04", "2025-04", "2025-04-21")
    h26 = inspect_window("2026-04", "2026-04", "2026-04-13")

    print("\n" + "=" * 72)
    print("COMPARACION DE CABECERAS REALES (.csv.gz): 2025 vs 2026")
    if h25 == h26:
        print("OK: exactamente las mismas columnas y en el mismo orden.")
    else:
        print(f"Solo en CSV 2025: {[c for c in h25 if c not in h26]}")
        print(f"Solo en CSV 2026: {[c for c in h26 if c not in h25]}")
        print(f"Mismo conjunto, distinto orden: {set(h25) == set(h26)}")

if __name__ == "__main__":
    main()