"""
Projet UE12 - Qualité, intégrité et disponibilité des données

Veille mensuelle des décisions de la cour d'appel de Poitiers,
par chambre et par domaine juridique.

Source : API JUDILIBRE (Cour de cassation), catalogue PISTE.

Objectifs :
    - Vérifier la disponibilité de l'API.
    - Récupérer les décisions judiciaires du mois précédent.
    - Contrôler la qualité et l'intégrité des données.
    - Identifier les doublons et isoler les données incorrectes.
    - Générer un fichier Excel de synthèse.

Installation :
    pip install -r requirements.txt

Exécution manuelle :
    python3 projet.py

Scénarios configurables dans le fichier .env :
    normal        : utilisation de la vraie API (par défaut).
    qualite       : simulation de données partiellement incorrectes.
    qualite_grave : simulation d'un taux de rejet supérieur à 50 %.
    panne         : simulation d'une indisponibilité de l'API.

Les contrôles qualité sont vérifiés par des tests unitaires
dans test_projet.py.

L'automatisation mensuelle, les relances et les envois de mails
sont gérés par Apache Airflow dans dags/judilibre_dag.py.
"""

import logging
import os
from datetime import date, datetime, timedelta

import pandas as pd
import requests
from dotenv import load_dotenv

# ============================================================
# 0. CONFIGURATION
# ============================================================

# Dossier du projet (utile quand Airflow lance le script depuis ailleurs)
DOSSIER = os.path.dirname(os.path.abspath(__file__))

load_dotenv(os.path.join(DOSSIER, ".env"))  # lit le .env (les secrets ne sont jamais dans le code)

# Scénario de démo, choisi dans le .env (SCENARIO=...)
#   normal        . vraie API, tout va bien
#   qualite       . fausses données avec quelques erreurs (rejetées, le reste part)
#   qualite_grave . fausses données presque toutes fausses (coupe-circuit, rien ne part)
#   panne         . mauvaise adresse d'API (le healthcheck échoue)
SCENARIO = os.getenv("SCENARIO", "normal")

UTILISER_API = SCENARIO in ("normal", "panne")   # sinon, fausses données
JURIDICTION = "ca"                # ca = cour d'appel
SIEGE = "ca_poitiers"             # cour d'appel de Poitiers
FICHIER_SORTIE = os.path.join(DOSSIER, "output", "decisions_ca_poitiers.xlsx")

TOKEN_URL = "https://sandbox-oauth.piste.gouv.fr/api/oauth/token"
API_URL = "https://sandbox-api.piste.gouv.fr/cassation/judilibre/v1.0"
if SCENARIO == "panne":
    API_URL = "https://sandbox-api.piste.gouv.fr/cassation/judilibre/v0.0"  # adresse qui n'existe pas

logging.basicConfig(
    format="%(asctime)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)


def mois_precedent():
    """Renvoie le premier et le dernier jour du mois précédent."""
    premier_du_mois = date.today().replace(day=1)
    fin = premier_du_mois - timedelta(days=1)
    debut = fin.replace(day=1)
    return debut.isoformat(), fin.isoformat()


# ============================================================
# 1. RISQUE RETARDS / PANNES . vérifier que l'API répond
# ============================================================

def get_token():
    """Demande un jeton d'accès à PISTE avec les identifiants du .env."""
    reponse = requests.post(
        TOKEN_URL,
        data={
            "grant_type": "client_credentials",
            "client_id": os.getenv("PISTE_CLIENT_ID"),
            "client_secret": os.getenv("PISTE_CLIENT_SECRET"),
            "scope": "openid",
        },
        timeout=10,
    )
    reponse.raise_for_status()
    return reponse.json()["access_token"]


def healthcheck():
    """Vérifie que l'API répond. Si non, la tâche échoue et Airflow la relance (retries)."""
    if not UTILISER_API:
        logging.info("Mode fausses données, pas de healthcheck")
        return True

    try:
        reponse = requests.get(
            API_URL + "/healthcheck",
            headers={"Authorization": "Bearer " + get_token()},
            timeout=10,
        )
        reponse.raise_for_status()
    except requests.RequestException as erreur:
        logging.error("API indisponible (%s)", erreur)
        raise ConnectionError("API indisponible")

    logging.info("API disponible")
    return True


# ============================================================
# 2. EXTRACT . récupérer les décisions du mois
# ============================================================

def fausses_donnees():
    """Petit jeu de test avec des décisions fictives, dont quelques erreurs exprès."""
    return pd.DataFrame([
        {"id": "a01", "decision_date": "2026-11-03", "jurisdiction": "ca", "location": "ca_poitiers", "chamber": "civ", "nac": "80J", "number": "24/00101", "solution": "Confirmation", "themes": ["Contrat de travail"]},
        {"id": "a02", "decision_date": "2026-11-05", "jurisdiction": "ca", "location": "ca_poitiers", "chamber": "soc", "nac": "80M", "number": "24/00102", "solution": "Infirmation", "themes": ["Licenciement"]},
        {"id": "a03", "decision_date": "2026-11-07", "jurisdiction": "ca", "location": "ca_poitiers", "chamber": "civ", "nac": "50D", "number": "24/00103", "solution": "Confirmation", "themes": ["Assurance"]},
        {"id": "a04", "decision_date": "2026-11-12", "jurisdiction": "ca", "location": "ca_poitiers", "chamber": "civ", "nac": "50D", "number": "24/00104", "solution": "Confirmation", "themes": ["Assurance"]},
        {"id": "a05", "decision_date": "2026-11-14", "jurisdiction": "ca", "location": "ca_poitiers", "chamber": "fam", "nac": "28A", "number": "24/00105", "solution": "Infirmation partielle", "themes": ["Divorce"]},
        {"id": "a06", "decision_date": "2026-11-19", "jurisdiction": "ca", "location": "ca_poitiers", "chamber": "soc", "nac": "80J", "number": "24/00106", "solution": "Confirmation", "themes": ["Licenciement"]},
        {"id": "a07", "decision_date": "2026-11-21", "jurisdiction": "ca", "location": "ca_poitiers", "chamber": "com", "nac": "38E", "number": "24/00107", "solution": "Confirmation", "themes": []},
        {"id": "a08", "decision_date": "2026-11-26", "jurisdiction": "ca", "location": "ca_poitiers", "chamber": "civ", "nac": "72D", "number": "24/00108", "solution": "Infirmation", "themes": ["Bail"]},
        # --- lignes fausses pour la démo qualité ---
        {"id": "",    "decision_date": "2026-11-10", "jurisdiction": "ca", "location": "ca_poitiers", "chamber": "civ", "nac": "72D", "number": "24/00109", "solution": "Confirmation", "themes": ["Bail"]},
        {"id": "a10", "decision_date": "10/11/2026", "jurisdiction": "ca", "location": "ca_poitiers", "chamber": "civ", "nac": "72D", "number": "24/00110", "solution": "Confirmation", "themes": ["Bail"]},
        {"id": "a11", "decision_date": "2030-01-01", "jurisdiction": "ca", "location": "ca_poitiers", "chamber": "civ", "nac": "72D", "number": "24/00111", "solution": "Confirmation", "themes": ["Bail"]},
        {"id": "a12", "decision_date": "2026-11-15", "jurisdiction": "ca", "location": "ca_bordeaux", "chamber": "civ", "nac": "72D", "number": "24/00112", "solution": "Confirmation", "themes": ["Bail"]},
        {"id": "a03", "decision_date": "2026-11-07", "jurisdiction": "ca", "location": "ca_poitiers", "chamber": "civ", "nac": "50D", "number": "24/00103", "solution": "Confirmation", "themes": ["Assurance"]},
    ])


def extract():
    """Renvoie un DataFrame avec une ligne par décision du mois précédent."""
    logging.info("Scénario . %s", SCENARIO)
    if not UTILISER_API:
        logging.info("Extraction depuis les fausses données")
        df = fausses_donnees()
        if SCENARIO == "qualite_grave":
            # on ne garde que 2 bonnes lignes, toutes les erreurs restent
            df = pd.concat([df.iloc[:2], df.iloc[8:]], ignore_index=True)
        return df

    debut, fin = mois_precedent()
    logging.info("Extraction des décisions du %s au %s", debut, fin)
    reponse = requests.get(
        API_URL + "/export",
        headers={"Authorization": "Bearer " + get_token()},
        params={
            "jurisdiction": JURIDICTION,
            "location": SIEGE,
            "date_start": debut,
            "date_end": fin,
            "batch": 0,          # numéro du lot (0 = le premier)
            "batch_size": 1000,
        },
        timeout=30,
    )
    if reponse.status_code != 200:
        # Affiche le message de l'API pour comprendre l'erreur
        logging.error("L'API a refusé la requête (%s) . %s", reponse.status_code, reponse.text[:500])
    reponse.raise_for_status()
    decisions = reponse.json().get("results", [])
    logging.info("%s décisions reçues de l'API", len(decisions))
    return pd.DataFrame(decisions)


# ============================================================
# 3. TRANSFORM . RISQUE FORMAT / QUALITÉ
# ============================================================

def date_valide(texte):
    """Vrai si la date est au format AAAA-MM-JJ et pas dans le futur."""
    try:
        jour = datetime.strptime(str(texte), "%Y-%m-%d").date()
    except ValueError:
        return False
    return jour <= date.today()


def motif_rejet(ligne):
    """Renvoie la raison du rejet, ou une chaîne vide si la ligne est bonne."""
    if not ligne["id"]:
        return "Identifiant manquant"
    if not date_valide(ligne["decision_date"]):
        return "Date invalide ou dans le futur"
    if ligne["jurisdiction"] != JURIDICTION or ligne["location"] != SIEGE:
        return "Mauvaise juridiction"
    if not ligne["chamber"]:
        return "Chambre manquante"
    if not nac_valide(ligne["nac"]):
        return "Code NAC manquant ou mal formé"
    return ""


# Grands domaines de la Nomenclature des Affaires Civiles (NAC)
# Le premier chiffre du code NAC donne la grande matière du droit.
# Source . Cour de cassation, groupe de travail sur l'open data des décisions
DOMAINES_NAC = {
    "1": "Droit des personnes",
    "2": "Droit de la famille",
    "3": "Droit des affaires",
    "4": "Entreprises en difficulté",
    "5": "Droit des contrats",
    "6": "Responsabilité et quasi-contrats",
    "7": "Biens, propriété littéraire et artistique",
    "8": "Relations du travail et protection sociale",
    "9": "Relations avec les personnes publiques",
}


def nac_valide(code):
    """Vrai si le code NAC a le bon format . 2 chiffres puis 1 lettre (ex. 80J)."""
    code = str(code)
    return len(code) == 3 and code[:2].isdigit() and code[2].isalpha()


def domaine(code):
    """Traduit un code NAC en grand domaine du droit."""
    return DOMAINES_NAC.get(str(code)[0], "Inconnu")


def transform(df):
    """Contrôle la qualité. Renvoie (bonnes lignes, rejets)."""
    logging.info("Lignes reçues . %s", len(df))
    if df.empty:
        raise ValueError("Aucune décision reçue, rien à envoyer")

    colonnes = ["id", "decision_date", "jurisdiction", "location", "chamber", "nac", "number", "solution"]
    df = df.reindex(columns=colonnes).copy()   # garde seulement les champs utiles
    df["motif_rejet"] = df.apply(motif_rejet, axis=1)

    # Doublons . même identifiant vu deux fois, on garde le premier
    doublons = df.duplicated(subset="id", keep="first") & (df["motif_rejet"] == "")
    df.loc[doublons, "motif_rejet"] = "Doublon"

    rejets = df[df["motif_rejet"] != ""]
    bonnes = df[df["motif_rejet"] == ""].drop(columns="motif_rejet")

    for _, ligne in rejets.iterrows():
        logging.warning("Ligne rejetée (%s) . %s", ligne["number"], ligne["motif_rejet"])

    # Coupe-circuit . trop de rejets = données pas fiables, on n'envoie rien
    taux = len(rejets) / len(df)
    if taux > 0.5:
        raise ValueError(f"{taux:.0%} de lignes rejetées, données jugées non fiables")

    bonnes["domaine"] = bonnes["nac"].apply(domaine)
    logging.info("Lignes valides . %s, rejetées . %s", len(bonnes), len(rejets))
    return bonnes, rejets


# ============================================================
# 4. LOAD . écrire l'Excel
# ============================================================

def load(bonnes, rejets):
    """Ecrit un Excel avec 3 onglets."""
    os.makedirs(os.path.join(DOSSIER, "output"), exist_ok=True)

    par_chambre = (
        bonnes.groupby("chamber")
        .size()
        .reset_index(name="nb_decisions")
        .sort_values("nb_decisions", ascending=False)
    )

    # Grand domaine du droit (déduit du code NAC)
    par_domaine = (
        bonnes.groupby("domaine")
        .size()
        .reset_index(name="nb_decisions")
        .sort_values("nb_decisions", ascending=False)
    )

    with pd.ExcelWriter(FICHIER_SORTIE) as fichier:
        par_domaine.to_excel(fichier, sheet_name="Par domaine", index=False)
        par_chambre.to_excel(fichier, sheet_name="Par chambre", index=False)
        bonnes.to_excel(fichier, sheet_name="Decisions", index=False)
        rejets.astype(str).to_excel(fichier, sheet_name="Rejets", index=False)

    logging.info("Excel écrit . %s", FICHIER_SORTIE)
    print(par_domaine.to_string(index=False))
    print()
    print(par_chambre.to_string(index=False))


# ============================================================
# 5. PIPELINE COMPLET
# ============================================================

def pipeline():
    healthcheck()
    df = extract()
    bonnes, rejets = transform(df)
    load(bonnes, rejets)


if __name__ == "__main__":
    pipeline()
