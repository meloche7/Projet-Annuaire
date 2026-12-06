"""DAG Airflow . veille mensuelle des décisions de la cour d'appel de Poitiers.

healthcheck  >>  etl  >>  envoi_mail      (tout va bien . l'Excel part par mail)
     \\          /
      mail_alerte                          (une tâche échoue . mail d'alerte)
"""
import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.smtp.operators.smtp import EmailOperator
from airflow.providers.standard.operators.python import PythonOperator

# Permet d'importer projet.py, qui est dans le dossier au-dessus de dags/
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import projet  # noqa: E402

# Destinataire lu dans le .env 
def lire_adresses(nom_variable, defaut=""):
    """Lit une liste d'adresses séparées par des virgules dans le .env."""
    valeur = os.getenv(nom_variable, defaut)
    return [a.strip() for a in valeur.split(",") if a.strip()]


# Adresses lues dans le .env
DESTINATAIRES = lire_adresses("MAIL_DESTINATAIRE")   # reçoivent l'Excel
ADMIN = lire_adresses("MAIL_ADMIN") or DESTINATAIRES  # reçoit les alertes

def etl_pipeline():
    """Enchaîne les 3 étapes de l'ETL, comme dans le TD3 (partie 3.5.1)."""
    df = projet.extract()
    bonnes, rejets = projet.transform(df)
    projet.load(bonnes, rejets)


default_args = {
    "owner": "groupe2",
    "start_date": datetime(2026, 12, 1),
    "retries": 2,                          # Airflow relance une tâche ratée 2 fois
    "retry_delay": timedelta(seconds=30),  # en attendant 30 secondes entre deux essais
}

with DAG(
    "judilibre_ca_poitiers",
    default_args=default_args,
    schedule="@monthly",   # le 1er de chaque mois
    catchup=False,
) as dag:

    healthcheck_task = PythonOperator(
        task_id="healthcheck",
        python_callable=projet.healthcheck,
    )

    etl_task = PythonOperator(
        task_id="etl",
        python_callable=etl_pipeline,
        retries=0,   # si les données sont fausses, relancer ne sert à rien
    )

    email_task = EmailOperator(
        task_id="envoi_mail",
        to=[],
        bcc=DESTINATAIRES,
        subject="Décisions de la cour d'appel de Poitiers du mois",
        html_content="Bonjour,<br>Vous trouverez ci-joint les décisions du mois, "
                     "classées par domaine et par chambre.",
        files=[projet.FICHIER_SORTIE],
    )

    alerte_task = EmailOperator(
        task_id="mail_alerte",
        to=ADMIN,
        subject="ECHEC du pipeline Judilibre",
        html_content="Le pipeline a échoué. Aucun fichier n'a été envoyé.<br>"
                     "Voir les logs dans Airflow.",
        trigger_rule="one_failed",   # ne part que si une tâche au-dessus a échoué
        retries=0,
    )

    healthcheck_task >> etl_task >> email_task
    [healthcheck_task, etl_task] >> alerte_task
