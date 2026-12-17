import argparse
import json
import logging
import sys
import time
import urllib.error
import urllib.request
from importlib.resources import files
from pathlib import Path

from pyspark.sql import SparkSession

from gpd_top_10_enti_data_extraction.common.config import load_config
from gpd_top_10_enti_data_extraction.common.logging import setup_logging

logger = logging.getLogger(__name__)

# ==============================================================================
# CONFIGURAZIONE FILE E PARAMETRI AZURE
# ==============================================================================
QUERIES_FILE_PATH = files("gpd_top_10_enti_data_extraction.entrypoints").joinpath("queries_gpd_top_10_enti.json")
QUERIES_FILE_PATH_TEST = files("gpd_top_10_enti_data_extraction.entrypoints").joinpath(
    "queries_gpd_top_10_enti_test.json"
)
LOCAL_BACKUP_JSON_PATH = "test_output_gpd_top_10_enti_estrazione.json"
OUTPUT_JSON_FILENAME = "gpd_top_10_enti_results.json"

SECRETS_DIR = Path("/etc/dex/secrets")
BLOB_API_VERSION = "2018-11-09"
RETRY_WAITS_SECONDS = (5, 15)


# ==============================================================================
# FUNZIONI DI ESTRAZIONE DATI (LOGICA SPARK)
# ==============================================================================
def materialize_view(spark, view_name):
    """Forza il calcolo della vista in cache e ne stampa la durata su stdout."""
    start = time.perf_counter()
    spark.sql(f"SELECT COUNT(*) AS n FROM {view_name}").toJSON().collect()
    print(f"[DURATA] pre-calcolo vista {view_name}: {time.perf_counter() - start:.2f} s", flush=True)


def prepare_top10_views(spark):
    """Calcola e mette in cache una sola volta i dataset aggregati per i Top 10 enti."""
    logger.info("Pre-calcolo viste temporanee per i Top 10 enti...")

    spark.sql("""
        CREATE OR REPLACE TEMP VIEW tmp_top10_enti AS
        WITH ranked AS (
            SELECT
                COALESCE(after.company_name, 'N/D') AS ente,
                ROW_NUMBER() OVER (
                    ORDER BY COUNT(*) DESC, COALESCE(after.company_name, 'N/D')
                ) AS rango
            FROM pagopa.silver_gpd_payment_position
            WHERE op IN ('r', 'c', 'u')
              AND after.status IN ('VALID', 'PARTIALLY_PAID')
            GROUP BY COALESCE(after.company_name, 'N/D')
        )
        SELECT ente, rango
        FROM ranked
        WHERE rango <= 10
    """)
    if hasattr(spark, "catalog"):
        spark.catalog.cacheTable("tmp_top10_enti")
        materialize_view(spark, "tmp_top10_enti")

    spark.sql("""
        CREATE OR REPLACE TEMP VIEW tmp_top10_pagate_entro_scadenza AS
        WITH pp AS (
            SELECT
                p.after.id AS id,
                s.ente AS ente,
                s.rango AS rango
            FROM pagopa.silver_gpd_payment_position p
            JOIN tmp_top10_enti s
              ON COALESCE(p.after.company_name, 'N/D') = s.ente
            WHERE p.op IN ('r', 'c', 'u')
              AND p.after.status NOT IN ('DRAFT', 'INVALID')
              AND TIMESTAMP_MICROS(COALESCE(p.after.min_due_date, p.after.max_due_date))
                  BETWEEN DATE_TRUNC('MONTH', CURRENT_TIMESTAMP()) AND CURRENT_TIMESTAMP()
        ),
        puntuali AS (
            SELECT DISTINCT po.after.payment_position_id AS pp_id
            FROM pagopa.silver_gpd_payment_option po
            JOIN pp
              ON pp.id = po.after.payment_position_id
            JOIN pagopa.gold_payments g
              ON g.iuv = po.after.iuv
             AND g.pa_fiscal_code = po.after.organization_fiscal_code
            WHERE po.op IN ('r', 'c', 'u')
              AND g.payment_date_time <= CURRENT_TIMESTAMP()
              AND DATE_TRUNC('DAY', g.payment_date_time) <= DATE_TRUNC('DAY', TIMESTAMP_MICROS(po.after.due_date))
        )
        SELECT
            pp.rango,
            pp.ente AS ente,
            COUNT(*) AS posizioni_totali,
            SUM(CASE WHEN pu.pp_id IS NOT NULL THEN 1 ELSE 0 END) AS pagate_entro_scadenza,
            ROUND(100.0 * SUM(CASE WHEN pu.pp_id IS NOT NULL THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 1) AS percentuale
        FROM pp
        LEFT JOIN puntuali pu
          ON pu.pp_id = pp.id
        GROUP BY pp.rango, pp.ente
    """)
    if hasattr(spark, "catalog"):
        spark.catalog.cacheTable("tmp_top10_pagate_entro_scadenza")
        materialize_view(spark, "tmp_top10_pagate_entro_scadenza")

    spark.sql("""
        CREATE OR REPLACE TEMP VIEW tmp_top10_posizioni_aperte AS
        SELECT
            s.rango,
            s.ente AS ente,
            CASE
                WHEN UPPER(p.after.service_type) IN ('GPD', 'ACA', 'WISP') THEN UPPER(p.after.service_type)
                ELSE 'ALTRO'
            END AS sistema,
            COUNT(*) AS posizioni_aperte,
            ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY s.ente), 1) AS quota
        FROM pagopa.silver_gpd_payment_position p
        JOIN tmp_top10_enti s
          ON COALESCE(p.after.company_name, 'N/D') = s.ente
        WHERE p.op IN ('r', 'c', 'u')
          AND p.after.status IN ('VALID', 'PARTIALLY_PAID')
        GROUP BY
            s.rango,
            s.ente,
            CASE
                WHEN UPPER(p.after.service_type) IN ('GPD', 'ACA', 'WISP') THEN UPPER(p.after.service_type)
                ELSE 'ALTRO'
            END
    """)
    if hasattr(spark, "catalog"):
        spark.catalog.cacheTable("tmp_top10_posizioni_aperte")
        materialize_view(spark, "tmp_top10_posizioni_aperte")


def clear_top10_views(spark):
    """Rilascia la cache delle viste temporanee."""
    if not hasattr(spark, "catalog"):
        return
    for view_name in ("tmp_top10_posizioni_aperte", "tmp_top10_pagate_entro_scadenza", "tmp_top10_enti"):
        if spark.catalog.tableExists(view_name):
            spark.catalog.uncacheTable(view_name)


def execute_queries_to_json(spark, queries):
    """Esegue ogni query su Spark SQL e raggruppa i risultati in un unico JSON."""
    risultati = []

    for item in queries:
        query_id = item["query-data-id"]
        sql_query = item["sql"].strip().rstrip(";")

        logger.info("Esecuzione query-data-id='%s'", query_id)
        start = time.perf_counter()
        try:
            df = spark.sql(sql_query)
            # Converte ogni riga estratta in oggetto JSON e la associa al suo query-data-id
            rows = df.toJSON().collect()
        finally:
            # stdout, visibile nei log "stdout" del driver CDE
            print(
                f"[DURATA] query-data-id='{query_id}': {time.perf_counter() - start:.2f} s",
                flush=True,
            )
        risultati.append(
            {
                "query-data-id": query_id,
                "valori": [json.loads(row) for row in rows],
            }
        )

    # Restituisce l'intero dizionario formattato come stringa JSON
    return json.dumps({"queries": risultati}, indent=2, ensure_ascii=False, default=str)


# ==============================================================================
# FUNZIONI DI INVIO SU AZURE BLOB STORAGE (TRASPORTO)
# ==============================================================================
def read_sas_token(credential, secrets_dir=None):
    """Legge il file sas_token montato da CDE in /etc/dex/secrets/<credential>/sas_token."""
    base_dir = secrets_dir if secrets_dir is not None else SECRETS_DIR
    secret_file = base_dir / credential / "sas_token"
    if not secret_file.exists():
        sys.exit(f"SAS token non trovato in {secret_file}: monta la workload credential {credential} sul job")
    return secret_file.read_text(encoding="utf-8").strip()


def upload_blob(account, container, blob, data, sas_token):
    """Carica i byte su Azure Blob Storage tramite HTTP PUT autenticato con SAS token."""
    url = f"https://{account}.blob.core.windows.net/{container}/{blob}?{sas_token.lstrip('?')}"
    headers = {
        "x-ms-version": BLOB_API_VERSION,
        "x-ms-blob-type": "BlockBlob",
        "Content-Type": "application/json",
    }
    request = urllib.request.Request(url, data=data, method="PUT", headers=headers)
    for wait in (*RETRY_WAITS_SECONDS, None):
        try:
            with urllib.request.urlopen(request, timeout=120) as response:
                return response.status
        except urllib.error.HTTPError as error:
            if wait is None or not (error.code >= 500 or error.code == 429):
                raise
        except (urllib.error.URLError, TimeoutError):
            if wait is None:
                raise
        time.sleep(wait)
    raise AssertionError("non raggiungibile: l'ultimo tentativo restituisce o rilancia")


# ==============================================================================
# FLUSSO PRINCIPALE DEL JOB
# ==============================================================================
def main(argv=None):
    # --------------------------------------------------------------------------
    # STEP 1: Lettura dei parametri da riga di comando e configurazione
    # --------------------------------------------------------------------------
    parser = argparse.ArgumentParser()
    parser.add_argument("--database", help="database in cui il job scrive")
    parser.add_argument("--input-database", help="database delle tabelle delle input port")
    parser.add_argument("--from", dest="date_from", help="inizio dell'intervallo da elaborare, ISO 8601")
    parser.add_argument("--to", dest="date_to", help="fine dell'intervallo da elaborare, ISO 8601")
    parser.add_argument("--account", help="storage account di Azure")
    parser.add_argument("--container", help="container dei blob")
    parser.add_argument("--credential", help="workload credential con il file sas_token")
    parser.add_argument("--prefix", help="cartella nel container: il nome del data product")
    parser.add_argument("--dry-run", action="store_true", help="valida e logga il JSON senza caricarlo su Azure")
    args = parser.parse_args(argv)

    config = load_config()
    setup_logging(config.log_level)
    logger.info("Avvio in %s con %s", config.env, vars(args))

    # --------------------------------------------------------------------------
    # STEP 2: Inizializzazione della sessione Spark (con supporto metastore Hive/Impala)
    # --------------------------------------------------------------------------
    spark = SparkSession.builder.appName("gpd_top_10_enti_data_extraction").getOrCreate()

    # --------------------------------------------------------------------------
    # STEP 3: Lettura e validazione del file JSON contenente le query
    # --------------------------------------------------------------------------
    target_path = QUERIES_FILE_PATH_TEST if config.env == "test" else QUERIES_FILE_PATH
    try:
        raw_queries = (
            Path(target_path).read_text(encoding="utf-8")
            if isinstance(target_path, (str, Path))
            else target_path.read_text(encoding="utf-8")
        )
    except FileNotFoundError:
        logger.error("File delle query non trovato: %s", target_path)
        return

    data = json.loads(raw_queries)
    queries = data["queries"] if isinstance(data, dict) else data

    if not queries:
        logger.warning("Nessuna query presente in %s", QUERIES_FILE_PATH)
        return

    # --------------------------------------------------------------------------
    # STEP 4: Pre-calcolo viste Top 10 ed esecuzione delle query
    # --------------------------------------------------------------------------
    if config.env != "test":
        prepare_top10_views(spark)

    try:
        json_output = execute_queries_to_json(spark, queries)
    finally:
        if config.env != "test":
            clear_top10_views(spark)

    # --------------------------------------------------------------------------
    # STEP 5: Salvataggio (locale in dev, Azure Blob Storage negli altri ambienti)
    # --------------------------------------------------------------------------
    if config.env == "dev":
        output_path = Path(LOCAL_BACKUP_JSON_PATH)
        output_path.write_text(json_output, encoding="utf-8")
        logger.info("File JSON di sviluppo salvato in: %s", output_path.resolve())
        logger.info("Contenuto estratto:\n%s", json_output)
        return
    if args.dry_run:
        logger.info("Dry-run attivo: JSON generato correttamente (%d byte)", len(json_output.encode("utf-8")))
        logger.info("Anteprima JSON:\n%s", json_output)
        return

    missing = [f"--{name}" for name in ("account", "container", "credential") if not getattr(args, name)]
    if missing:
        parser.error(f"per caricare su Azure mancano {', '.join(missing)}")

    sas_token = read_sas_token(args.credential)
    blob_path = f"{args.prefix}/{OUTPUT_JSON_FILENAME}" if args.prefix else OUTPUT_JSON_FILENAME

    logger.info("Invio file JSON su Azure: %s/%s/%s", args.account, args.container, blob_path)
    status = upload_blob(
        account=args.account,
        container=args.container,
        blob=blob_path,
        data=json_output.encode("utf-8"),
        sas_token=sas_token,
    )
    logger.info("Esportazione JSON su Azure completata (HTTP %s).", status)


if __name__ == "__main__":
    main()
