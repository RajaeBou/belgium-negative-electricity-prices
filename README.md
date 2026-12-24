# Quand l'électricité devient gratuite : les prix négatifs en Belgique (2024–2026)

Projet BI de fin de formation (Technofutur TIC) : à quels moments les prix de gros
day-ahead de l'électricité deviennent-ils négatifs en Belgique, et dans quelles conditions ?

## Architecture

API publiques → extraction Python → fichiers bruts → staging SQL Server → SSIS → entrepôt de données → Power BI

## Sources

| Source | Données | Grain |
|---|---|---|
| Energy-Charts | Prix day-ahead BE (€/MWh) | Heure, puis quart d'heure dès 10/2025 |
| Elia Open Data (ods001, ods032, ods031) | Charge, production solaire et éolienne (MW) | Quart d'heure |
| Nager.Date | Jours fériés belges | Jour |
| Open-Meteo | Ensoleillement, vent, température | Heure × 12 points |
| Statbel | Population par province | Année |

## Reproduire l'extraction

pip install -r requirements.txt
python src/extraction.py

La population Statbel se télécharge à la main (fichiers XLSX) dans `data/raw/population/`.
Les données ne sont pas publiées dans ce dépôt : le script les retélécharge.

## Avancement

- [x] Extraction des 7 sources, conversion en CSV, contrôles
- [x] Staging SQL Server
- [x] Transformations SSIS et entrepôt de données
- [x] Rapport Power BI
