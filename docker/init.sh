#!/bin/bash
set -e

DATA_DIR="/data"
BASE_URL="https://odre.opendatasoft.com/api/explore/v2.1/catalog/datasets"

DATASETS=(
  "eco2mix-national-cons-def"
  "eco2mix-regional-cons-def"
  "eco2mix-metropoles-tr"
  "consommation-quotidienne-brute-regionale"
  "monitoring-capacites-echanges-cwe-2021-2022"
  "monitoring-capacites-echanges-cwe"
  "monitoring-capacites-echanges-core-2022"
  "rayonnement-solaire-vitesse-vent-tri-horaires-regionaux"
  "temperature-quotidienne-departementale"
)

mkdir -p "$DATA_DIR"

echo "1) Verification / telechargement des datasets RTE (ODRE)..."
for id in "${DATASETS[@]}"; do
  target="$DATA_DIR/${id}.csv"
  if [ -s "$target" ]; then
    size_mb=$(du -m "$target" | cut -f1)
    echo "  [OK] ${id}.csv deja present (${size_mb} Mo)"
  else
    echo "  [DL] Telechargement de ${id}.csv..."
    curl -fSL "${BASE_URL}/${id}/exports/csv?delimiter=%3B" -o "${target}.part"
    mv "${target}.part" "$target"
    size_mb=$(du -m "$target" | cut -f1)
    echo "  [OK] ${id}.csv telecharge (${size_mb} Mo)"
  fi
done

echo "2) Attente du NameNode HDFS..."
until curl -sf "http://namenode:9870/webhdfs/v1/?op=LISTSTATUS" > /dev/null; do
  sleep 2
done
echo "HDFS disponible."

echo "3) Envoi des fichiers bruts vers HDFS (/bronze/rte)..."
python3 - <<'EOF'
from pathlib import Path
from hdfs import InsecureClient

client = InsecureClient("http://namenode:9870", user="root")
client.makedirs("/bronze/rte")
client.makedirs("/gold/rte")

data_dir = Path("/data")
total = 0

for csv_file in sorted(data_dir.glob("*.csv")):
    local_size = csv_file.stat().st_size
    hdfs_path = f"/bronze/rte/{csv_file.name}"
    st = client.status(hdfs_path, strict=False)
    if st is not None and st.get("length") == local_size:
        print(f"  [SKIP] {hdfs_path} deja present ({local_size / (1024**2):.1f} Mo)", flush=True)
    else:
        print(f"  [PUT] {csv_file.name} ({local_size / (1024**2):.1f} Mo) -> {hdfs_path}", flush=True)
        client.upload(hdfs_path, str(csv_file), overwrite=True, chunk_size=4 * 1024 * 1024)
    total += local_size

print(f"Termine : {total / (1024**3):.2f} Go disponibles dans HDFS /bronze/rte", flush=True)
EOF
