#!/bin/bash
set -e  # Hentikan script langsung jika ada perintah yang gagal

# Konfigurasi Kerberos & Impala
KEYTAB_FILE="cml_user1.keytab"
PRINCIPAL="cml_user1@ZILOG.ZIL"
HOST="wkr-01.zilog.zil"
DB="default"
CA_CERT="cm-auto-global_cacerts.pem"

# 1. Validasi parameter query dari argumen pertama ($1)
QUERY="$1"
if [ -z "$QUERY" ]; then
    echo "Error: Parameter query SQL (\$1) kosong!"
    exit 1
fi

# 2. Parsing sisa argumen ($2, $3, dst.) sebagai --var untuk impala-shell
shift
VAR_ARGS=()
for param in "$@"; do
    if [[ "$param" == --var=* ]]; then
        VAR_ARGS+=("$param")
    else
        VAR_ARGS+=(--var="$param")
    fi
done

# 3. Isolasi Kerberos Ticket Cache & bersihkan otomatis saat selesai/error
export KRB5CCNAME=/tmp/krb5cc_$$
trap 'kdestroy || true' EXIT

# 4. Authenticate menggunakan keytab
echo "Melakukan kinit untuk $PRINCIPAL..."
kinit -kt "$KEYTAB_FILE" "$PRINCIPAL"

# 5. Eksekusi impala-shell langsung menggunakan -q
echo "Menjalankan query..."
impala-shell \
    -i "$HOST" \
    -d "$DB" \
    -k \
    --ssl \
    --ca_cert="$CA_CERT" \
    -q "$QUERY" \
    "${VAR_ARGS[@]}"