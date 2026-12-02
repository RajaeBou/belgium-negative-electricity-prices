"""
extraction.py — Pipeline d'extraction du projet « Prix négatifs de l'électricité en Belgique ».

Sources :
  prix        Energy-Charts : prix day-ahead BE                 (par mois)
  elia        Elia : ods001 charge, ods032 solaire, ods031 éolien (par mois)
  feries      Nager.Date : jours fériés BE                       (années de la période)
  meteo       Open-Meteo : 12 points horaires                    (toute la période)
  population  Statbel : fichiers XLSX téléchargés à la main      (fichiers présents)

Exemples :
  python src/extraction.py
  python src/extraction.py --sources prix elia --debut 2026-09 --fin 2026-09 --force
  python src/extraction.py --sources meteo --force
"""
import argparse
import datetime as dt
import gzip
import json
import time
from pathlib import Path

import pandas as pd
import requests

# --- Chemins : toujours relatifs à la racine du projet ---
RACINE = Path(__file__).resolve().parent.parent
RAW = RACINE / "data" / "raw"
CSV = RACINE / "data" / "csv"
REF = RACINE / "reference"

# --- Période d'étude (mois belges) : à modifier ici seulement ---
PERIODE_DEBUT = "2024-01"
PERIODE_FIN = "2026-09"

ELIA = "https://opendata.elia.be/api/explore/v2.1/catalog/datasets"
PRIX_URL = "https://api.energy-charts.info/price"
FERIES_URL = "https://date.nager.at/api/v3/PublicHolidays/{annee}/BE"
METEO_URL = "https://archive-api.open-meteo.com/v1/archive"
DATASETS_ELIA = ["ods001", "ods032", "ods031"]
TOUTES_SOURCES = ["prix", "elia", "feries", "meteo", "population"]

POINTS_METEO = {   # nom = région Elia : (latitude, longitude)
    "Antwerp": (51.22, 4.40),        "East-Flanders": (51.05, 3.72),
    "West-Flanders": (51.21, 3.22),  "Flemish-Brabant": (50.88, 4.70),
    "Limburg": (50.93, 5.34),        "Brussels": (50.85, 4.35),
    "Walloon-Brabant": (50.72, 4.61), "Hainaut": (50.45, 3.95),
    "Liège": (50.63, 5.57),          "Namur": (50.47, 4.87),
    "Luxembourg": (49.68, 5.82),     "Federal": (51.60, 2.90),  # mer du Nord
}


# ======================= Outils =======================
def maintenant_utc():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def bornes_utc(m):
    """Mois belge -> bornes UTC (début inclus, fin exclue), en texte."""
    debut = pd.Timestamp(m.start_time).tz_localize("Europe/Brussels").tz_convert("UTC")
    fin = pd.Timestamp((m + 1).start_time).tz_localize("Europe/Brussels").tz_convert("UTC")
    return debut.strftime("%Y-%m-%dT%H:%M:%SZ"), fin.strftime("%Y-%m-%dT%H:%M:%SZ")


def bornes_periode_utc():
    """Toute la période d'étude -> bornes UTC (Timestamp)."""
    debut, _ = bornes_utc(pd.Period(PERIODE_DEBUT, freq="M"))
    _, fin = bornes_utc(pd.Period(PERIODE_FIN, freq="M"))
    return pd.Timestamp(debut), pd.Timestamp(fin)


def ecrire_csv(df, chemin):
    chemin.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(chemin, index=False, encoding="utf-8")


# ======================= 1. Prix (par mois) =======================
def extraire_prix(m, force=False):
    fichier = RAW / "prix_be" / f"prix_BE_{m}.json"
    if fichier.exists() and not force:
        print(f"  prix {m} : déjà présent")
        return
    fichier.parent.mkdir(parents=True, exist_ok=True)
    params = {"bzn": "BE", "start": str(m.start_time.date()), "end": str(m.end_time.date())}
    while True:
        r = requests.get(PRIX_URL, params=params, timeout=120)
        if r.status_code == 429:                       # trop d'appels : on attend
            time.sleep(int(r.headers.get("Retry-After", 60)))
            continue
        r.raise_for_status()
        break
    env = {"source": "energy-charts", "url": r.url,
           "extraction_utc": maintenant_utc(), "reponse": r.json()}
    fichier.write_text(json.dumps(env), encoding="utf-8")
    print(f"  prix {m} : {len(env['reponse']['price'])} prix téléchargés")
    time.sleep(31)                                     # max 2 appels / minute


def convertir_prix(m):
    fichier = RAW / "prix_be" / f"prix_BE_{m}.json"
    env = json.loads(fichier.read_text(encoding="utf-8"))
    js = env["reponse"]
    df = pd.DataFrame({"unix_seconds": js["unix_seconds"], "prix_eur_mwh": js["price"]})
    debut = pd.to_datetime(df["unix_seconds"], unit="s", utc=True)
    df["debut_utc"] = debut.dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    duree = debut.diff().shift(-1).dt.total_seconds() / 60
    df["duree_minutes"] = duree.fillna(duree.mode()[0]).astype(int)
    df["unite"] = js.get("unit")
    df["fichier_source"] = fichier.name
    df["extraction_utc"] = env["extraction_utc"]
    colonnes = ["debut_utc", "unix_seconds", "prix_eur_mwh", "duree_minutes",
                "unite", "fichier_source", "extraction_utc"]
    ecrire_csv(df[colonnes], CSV / "prix_be" / f"prix_BE_{m}.csv")


# ======================= 2. Elia (par mois) =======================
def extraire_elia(ds, m, force=False):
    fichier = RAW / "elia" / ds / f"{ds}_{m}.json.gz"
    if fichier.exists() and not force:
        print(f"  {ds} {m} : déjà présent")
        return
    fichier.parent.mkdir(parents=True, exist_ok=True)
    debut, fin = bornes_utc(m)
    params = {"where": f"datetime >= '{debut}' AND datetime < '{fin}'", "timezone": "UTC"}
    r = requests.get(f"{ELIA}/{ds}/exports/json", params=params, timeout=300)
    r.raise_for_status()
    donnees = r.json()
    env = {"source": "elia", "dataset": ds, "mois_belge": str(m), "url": r.url,
           "extraction_utc": maintenant_utc(), "nb_lignes": len(donnees), "reponse": donnees}
    with gzip.open(fichier, "wt", encoding="utf-8") as f:
        json.dump(env, f)
    print(f"  {ds} {m} : {len(donnees)} lignes téléchargées")
    time.sleep(2)


def convertir_elia(ds, m):
    fichier = RAW / "elia" / ds / f"{ds}_{m}.json.gz"
    with gzip.open(fichier, "rt", encoding="utf-8") as g:
        env = json.load(g)
    df = pd.DataFrame(env["reponse"])
    df["fichier_source"] = fichier.name
    df["extraction_utc"] = env["extraction_utc"]
    ecrire_csv(df, CSV / ds / f"{ds}_{m}.csv")


# ======================= 3. Jours fériés (par année) =======================
def extraire_feries(annee, force=False):
    fichier = RAW / "jours_feries" / f"feries_BE_{annee}.json"
    if fichier.exists() and not force:
        print(f"  jours fériés {annee} : déjà présent")
        return
    fichier.parent.mkdir(parents=True, exist_ok=True)
    r = requests.get(FERIES_URL.format(annee=annee), timeout=60)
    r.raise_for_status()
    env = {"source": "nager.date", "url": r.url,
           "extraction_utc": maintenant_utc(), "reponse": r.json()}
    fichier.write_text(json.dumps(env, ensure_ascii=False), encoding="utf-8")
    print(f"  jours fériés {annee} : {len(env['reponse'])} jours téléchargés")


def convertir_feries():
    morceaux = []
    for f in sorted((RAW / "jours_feries").glob("feries_BE_*.json")):
        env = json.loads(f.read_text(encoding="utf-8"))
        df = pd.DataFrame(env["reponse"])
        df["fichier_source"] = f.name
        df["extraction_utc"] = env["extraction_utc"]
        morceaux.append(df)
    feries = pd.concat(morceaux, ignore_index=True)
    for col in ["counties", "types"]:                  # listes -> texte
        if col in feries.columns:
            feries[col] = feries[col].apply(lambda v: ",".join(v) if isinstance(v, list) else v)
    ecrire_csv(feries, CSV / "jours_feries" / "feries_BE.csv")
    print(f"  jours fériés : {len(feries)} lignes converties")


# ======================= 4. Météo (toute la période) =======================
def extraire_meteo(region, lat, lon, force=False):
    fichier = RAW / "meteo" / f"meteo_{region.replace('è', 'e')}.json"
    if fichier.exists() and not force:
        print(f"  météo {region} : déjà présent")
        return
    fichier.parent.mkdir(parents=True, exist_ok=True)
    debut, fin = bornes_periode_utc()
    params = {
        "latitude": lat, "longitude": lon,
        "start_date": str(debut.date()), "end_date": str(fin.date()),
        "hourly": "temperature_2m,shortwave_radiation,wind_speed_100m",
        "timezone": "UTC",
    }
    r = requests.get(METEO_URL, params=params, timeout=120)
    r.raise_for_status()
    env = {"source": "open-meteo", "region": region, "latitude": lat, "longitude": lon,
           "url": r.url, "extraction_utc": maintenant_utc(), "reponse": r.json()}
    fichier.write_text(json.dumps(env, ensure_ascii=False), encoding="utf-8")
    print(f"  météo {region} : {len(env['reponse']['hourly']['time'])} heures téléchargées")
    time.sleep(1)


def convertir_meteo():
    debut, fin = bornes_periode_utc()
    for f in sorted((RAW / "meteo").glob("meteo_*.json")):
        env = json.loads(f.read_text(encoding="utf-8"))
        h = pd.DataFrame(env["reponse"]["hourly"])
        h["time"] = pd.to_datetime(h["time"], utc=True)
        # Ensoleillement = moyenne de l'heure précédente -> on le recule d'1 heure
        ray = h[["time", "shortwave_radiation"]].copy()
        ray["time"] = ray["time"] - pd.Timedelta(hours=1)
        df = h[["time", "temperature_2m", "wind_speed_100m"]].merge(ray, on="time", how="left")
        df = df[(df["time"] >= debut) & (df["time"] < fin)]
        df = df.rename(columns={"temperature_2m": "temperature_c",
                                "wind_speed_100m": "vent_100m_kmh",
                                "shortwave_radiation": "rayonnement_wm2"})
        df.insert(0, "debut_utc", df.pop("time").dt.strftime("%Y-%m-%dT%H:%M:%SZ"))
        df.insert(1, "region", env["region"])
        df["duree_minutes"] = 60
        df["latitude"] = env["latitude"]
        df["longitude"] = env["longitude"]
        df["fichier_source"] = f.name
        df["extraction_utc"] = env["extraction_utc"]
        ecrire_csv(df, CSV / "meteo" / f.name.replace(".json", ".csv"))
        print(f"  météo {env['region']} : {len(df)} lignes converties")


# ======================= 5. Population (fichiers manuels) =======================
def convertir_population():
    fichiers = sorted((RAW / "population").glob("TF_SOC_POP_STRUCT_*.xlsx"))
    if not fichiers:
        print("  population : aucun fichier dans data/raw/population/ "
              "(à télécharger à la main sur statbel.fgov.be)")
        return
    provinces = pd.read_csv(REF / "provinces_nis_elia.csv")
    morceaux = []
    for f in fichiers:
        annee = int(f.stem.split("_")[-1])
        df = pd.read_excel(f, usecols=["CD_PROV_REFNIS", "CD_RGN_REFNIS", "MS_POPULATION"])
        df["code_nis"] = df["CD_PROV_REFNIS"].fillna(df["CD_RGN_REFNIS"]).astype(int)  # Bruxelles
        agg = df.groupby("code_nis", as_index=False)["MS_POPULATION"].sum()
        agg["annee"] = annee
        agg["date_reference"] = f"{annee}-01-01"
        agg["fichier_source"] = f.name
        morceaux.append(agg)
        print(f"  population {annee} : {len(df)} lignes lues -> {len(agg)} zones")
    pop = pd.concat(morceaux, ignore_index=True).rename(columns={"MS_POPULATION": "population"})
    pop = pop.merge(provinces, on="code_nis", how="left")
    ecrire_csv(pop, CSV / "population" / "population_province.csv")
    print(f"  population : {len(pop)} lignes converties")


# ======================= Programme principal =======================
def main():
    p = argparse.ArgumentParser(description="Extraction et conversion des données du projet")
    p.add_argument("--sources", nargs="+", choices=TOUTES_SOURCES, default=TOUTES_SOURCES,
                   help="sources à traiter (par défaut : toutes)")
    p.add_argument("--debut", default=PERIODE_DEBUT,
                   help="premier mois belge pour prix et elia, ex. 2024-01")
    p.add_argument("--fin", default=PERIODE_FIN,
                   help="dernier mois belge pour prix et elia, ex. 2026-09")
    p.add_argument("--force", action="store_true",
                   help="retélécharge même si le fichier existe")
    args = p.parse_args()
    print("Sources :", ", ".join(args.sources))

    # --- Sources mensuelles ---
    if "prix" in args.sources or "elia" in args.sources:
        mois = pd.period_range(args.debut, args.fin, freq="M")
        print(f"\n### Prix / Elia : {mois[0]} -> {mois[-1]} ({len(mois)} mois)")
        for m in mois:
            print(f"\n== {m} ==")
            if "prix" in args.sources:
                extraire_prix(m, args.force)
                convertir_prix(m)
            if "elia" in args.sources:
                for ds in DATASETS_ELIA:
                    extraire_elia(ds, m, args.force)
                    convertir_elia(ds, m)

    # --- Sources sur toute la période d'étude ---
    if "feries" in args.sources:
        print("\n### Jours fériés")
        for annee in range(int(PERIODE_DEBUT[:4]), int(PERIODE_FIN[:4]) + 1):
            extraire_feries(annee, args.force)
        convertir_feries()

    if "meteo" in args.sources:
        print("\n### Météo")
        for region, (lat, lon) in POINTS_METEO.items():
            extraire_meteo(region, lat, lon, args.force)
        convertir_meteo()

    if "population" in args.sources:
        print("\n### Population")
        convertir_population()

    print("\nTerminé.")


if __name__ == "__main__":
    main()