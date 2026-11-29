"""Contrôle qualité de la zone Silver. Échoue (code de sortie 1) si une règle critique est violée,
ce qui bloque la suite du DAG Airflow."""
import sys

from pyspark.sql import functions as F

from common import REJECTS_PATH, SILVER_PATH, export_parquet, get_spark, read_hudi
from data_catalog import check_columns


def main() -> None:
    spark = get_spark("adia11-quality-check")
    silver = read_hudi(spark, SILVER_PATH).cache()

    total = silver.count()
    distinct_ids = silver.select("job_id").distinct().count()
    metrics = silver.agg(
        F.sum(F.col("title").isNull().cast("int")).alias("titres_nuls"),
        F.sum((F.col("city") == "Non précisée").cast("int")).alias("villes_inconnues"),
        F.sum((F.col("n_skills") == 0).cast("int")).alias("offres_sans_competence"),
        F.sum(F.col("posted_date").isNull().cast("int")).alias("dates_nulles"),
    ).first()
    try:
        rejets = spark.read.parquet(REJECTS_PATH).count()
    except Exception:  # noqa: BLE001 - dossier absent si aucun rejet
        rejets = 0

    # Gouvernance : le schéma réel de Silver doit correspondre au catalogue de données (data_catalog.py)
    missing_cols, unexpected_cols = check_columns(silver.columns, "silver_offres")
    n_schema_gaps = len(missing_cols) + len(unexpected_cols)
    if n_schema_gaps:
        print(f"[qualité] écart de schéma Silver : manquantes={missing_cols} inattendues={unexpected_cols}", flush=True)

    pct_sans_comp = round(100.0 * (metrics["offres_sans_competence"] or 0) / total, 2) if total else 100.0
    pct_villes = round(100.0 * (metrics["villes_inconnues"] or 0) / total, 2) if total else 100.0
    pct_rejets = round(100.0 * rejets / (rejets + total), 2) if (rejets + total) else 0.0

    # (règle, valeur mesurée, seuil, critique, ok)
    rules = [
        ("Silver non vide", float(total), 1.0, True, total >= 1),
        ("Doublons de job_id", float(total - distinct_ids), 0.0, True, total == distinct_ids),
        ("Titres nuls", float(metrics["titres_nuls"] or 0), 0.0, True, (metrics["titres_nuls"] or 0) == 0),
        ("Dates de publication nulles", float(metrics["dates_nulles"] or 0), 0.0, True,
         (metrics["dates_nulles"] or 0) == 0),
        ("% offres sans compétence détectée", pct_sans_comp, 35.0, False, pct_sans_comp <= 35.0),
        ("% villes non précisées", pct_villes, 10.0, False, pct_villes <= 10.0),
        ("% messages rejetés (quarantaine)", pct_rejets, 5.0, False, pct_rejets <= 5.0),
        ("Colonnes Silver non conformes au catalogue", float(n_schema_gaps), 0.0, False, n_schema_gaps == 0),
    ]
    report = spark.createDataFrame(
        [(name, value, threshold, "critique" if critical else "alerte", "OK" if ok else "KO")
         for name, value, threshold, critical, ok in rules],
        "regle string, valeur double, seuil double, gravite string, statut string",
    ).withColumn("calcule_le", F.current_timestamp())
    report.show(truncate=False)
    export_parquet(report, "quality_report")

    failures = [name for name, _v, _t, critical, ok in rules if critical and not ok]
    if failures:
        print(f"[qualité] ECHEC des règles critiques : {failures}", flush=True)
        sys.exit(1)
    print("[qualité] toutes les règles critiques sont respectées", flush=True)


if __name__ == "__main__":
    main()
