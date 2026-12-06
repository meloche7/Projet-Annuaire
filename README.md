# Veille mensuelle des décisions de la cour d'appel de Poitiers

Mini-projet UE12 *Qualité, intégrité et disponibilité des données* (ENSAR, groupe 2). Maxendre Bauthamy, Axelle Blanchet, Théo Roussel, Melie Bordage.

Chaque mois, le pipeline récupère les décisions rendues le mois précédent par la cour d'appel de Poitiers grâce à l'**API JUDILIBRE** (Cour de cassation, catalogue PISTE). Il contrôle la qualité des données, classe les décisions par grand domaine du droit et par chambre, puis envoie un fichier Excel par mail. Le tout est orchestré par **Apache Airflow**.

```
healthcheck  >>  etl  >>  envoi_mail      tout va bien, l'Excel part par mail (destinataires en copie cachée)
      \           /
       mail_alerte                         une tâche échoue, mail d'alerte (administrateur uniquement)
```

## Fichiers

| Fichier                 | Rôle                                                                 |
| ----------------------- | -------------------------------------------------------------------- |
| `projet.py`             | Le traitement Python (healthcheck, extract, transform, load)         |
| `dags/judilibre_dag.py` | Le DAG Airflow (ordre des tâches, relances, mails)                   |
| `test_projet.py`        | 10 tests pytest des contrôles qualité                                |
| `requirements.txt`      | Les librairies à installer                                           |
| `.env`                  | Identifiants et réglages. **Non versionné**, à créer (voir plus bas) |

## Contenu de l'Excel

`output/decisions_ca_poitiers.xlsx`, avec 4 onglets.

- **Par domaine** · nombre de décisions par grand domaine du droit. Le domaine vient du premier chiffre du code NAC (Nomenclature des Affaires Civiles).
- **Par chambre** · nombre de décisions par chambre de la cour d'appel.
- **Decisions** · la liste des décisions valides.
- **Rejets** · les lignes écartées, avec le motif du rejet.

## Les risques traités

| Risque               | Ce que fait le pipeline                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| -------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Format / qualité** | Chaque décision est contrôlée. Identifiant présent, date au format AAAA-MM-JJ et pas dans le futur, bonne juridiction, chambre renseignée, code NAC au bon format, pas de doublon. Les lignes fausses vont dans l'onglet Rejets avec leur motif. Au-delà de 50 % de rejets, le run s'arrête et rien n'est envoyé.                                                                                                                                                 |
| **Retards / pannes** | La tâche `healthcheck` vérifie que l'API répond avant tout traitement (timeout de 10 s). Si elle échoue, Airflow la relance 2 fois à 30 s d'intervalle. En cas d'échec définitif, les tâches suivantes ne tournent pas et un mail d'alerte part vers l'administrateur.                                                                                                                                                                                             |
| **Fuite de données** | Les identifiants PISTE et les adresses mail sont dans le `.env`, exclu de Git par le `.gitignore`. Le mot de passe du mail est stocké dans une connexion Airflow chiffrée, jamais dans un fichier. On ne conserve que les champs utiles des décisions, déjà pseudonymisées par la Cour de cassation, sans leur texte intégral. Les destinataires de l'Excel sont en copie cachée (ils ne voient pas les adresses des autres), et les alertes techniques ne vont qu'à l'administrateur. |

## Installation (macOS, Linux ou WSL Ubuntu, environ 10 minutes)

L'API PISTE refuse les connexions depuis GitHub Codespaces (erreur 403). Il faut lancer le projet sur un ordinateur personnel.

Sous WSL, travailler dans le système de fichiers Linux (`~`) et non dans `/mnt/c/...`, sinon tout est très lent. Installer d'abord `git`, `python3-pip` et `python3-venv` avec `sudo apt install -y git python3-pip python3-venv build-essential libpq-dev`.

```
git clone https://github.com/meloche7/Projet-Annuaire.git
cd Projet-Annuaire

python3 -m pip install --user uv
python3 -m uv venv --python 3.12 .venvAirflow
python3 -m uv pip install --python .venvAirflow/bin/python -r requirements.txt
source .venvAirflow/bin/activate
```

Sur Ubuntu 24.04, si `pip install --user` est refusé, ajouter `--break-system-packages` à la première commande, ou installer `uv` avec `pipx`.

### Le fichier .env

Créer un fichier `.env` à la racine du projet avec ces 5 lignes.

```
PISTE_CLIENT_ID=
PISTE_CLIENT_SECRET=
MAIL_DESTINATAIRE=
MAIL_ADMIN=
SCENARIO=normal
```

- `PISTE_CLIENT_ID` et `PISTE_CLIENT_SECRET` · identifiants OAuth d'une application **sandbox** PISTE abonnée à l'API JUDILIBRE. Ils ne sont nécessaires que pour les scénarios `normal` et `panne`. Les identifiants de production ne fonctionnent pas sur la sandbox.
- `MAIL_DESTINATAIRE` · adresse(s) qui reçoivent l'Excel. Plusieurs adresses possibles, séparées par des virgules sans espace (`alice@mail.fr,bob@mail.fr`). Elles sont placées en **copie cachée (bcc)** : chaque destinataire reçoit le mail sans voir les adresses des autres.
- `MAIL_ADMIN` · adresse(s) qui reçoivent uniquement le **mail d'alerte** en cas d'échec du pipeline. Si cette variable est vide ou absente, l'alerte est envoyée aux adresses de `MAIL_DESTINATAIRE`.
- `SCENARIO` · voir la partie « Rejouer les scénarios ».

Après toute modification du `.env`, relancer Airflow (`Ctrl+C` puis `airflow standalone`) pour que les nouvelles valeurs soient prises en compte. Une variable déjà présente dans le terminal (`export PISTE_CLIENT_SECRET=...`) peut aussi passer devant celle du `.env` : en cas de doute, `env | grep PISTE` doit ne rien afficher.

Restreindre les droits du fichier avec `chmod 600 .env`.

### Le mail

Le mot de passe du compte mail est enregistré dans une connexion Airflow, pas dans un fichier. `read -s` évite qu'il s'affiche à l'écran ou reste dans l'historique. Taper le mot de passe avec soin : rien ne s'affiche, et une faute de frappe donne une erreur `535 authentication failed` à l'envoi.

```
airflow db migrate

read -s SMTP_PWD
airflow connections add smtp_default --conn-type smtp \
  --conn-host smtp.univ-poitiers.fr --conn-port 465 \
  --conn-login "IDENTIFIANT_SEL" --conn-password "$SMTP_PWD" \
  --conn-extra '{"from_email": "prenom.nom@etu.univ-poitiers.fr", "disable_tls": true}'
unset SMTP_PWD
```

Remplacer `IDENTIFIANT_SEL` par l'identifiant de connexion SEL et `from_email` par l'adresse mail universitaire de l'expéditeur. Avec un compte de l'Université de Poitiers, l'accès IMAP/POP doit être activé sur mon-compte-sel.appli.univ-poitiers.fr.

L'expéditeur est le compte universitaire configuré ici. Les destinataires sont ceux du `.env` et peuvent être n'importe quelles adresses. Le mail peut mettre quelques minutes à arriver et atterrir dans les indésirables.

Si la connexion existe déjà (mauvais mot de passe, par exemple), la supprimer avant de la recréer : `airflow connections delete smtp_default`.

## Lancer le pipeline

```
source .venvAirflow/bin/activate
export AIRFLOW__CORE__DAGS_FOLDER=$(pwd)/dags
export AIRFLOW__CORE__LOAD_EXAMPLES=False
```

En ligne de commande.

```
airflow dags test judilibre_ca_poitiers
```

Pour tester une seule tâche (par exemple l'envoi du mail, sans rappeler l'API).

```
airflow tasks test judilibre_ca_poitiers envoi_mail 2026-12-06
```

Ou avec l'interface web.

```
airflow standalone
```

Ouvrir [http://localhost:8080](http://localhost:8080) et se connecter avec l'utilisateur `admin`. Le mot de passe s'affiche dans le terminal au démarrage. Cliquer sur le DAG `judilibre_ca_poitiers`, puis sur **Trigger**. Lancer une nouvelle exécution plutôt que de réinitialiser une exécution déjà échouée.

Sans Airflow, `python projet.py` lance le traitement et écrit l'Excel, sans envoyer de mail.

## Rejouer les scénarios

Changer la valeur de `SCENARIO` dans le `.env`, enregistrer, puis relancer `airflow dags test judilibre_ca_poitiers`. Penser à remettre `SCENARIO=normal` à la fin.

| `SCENARIO`      | Ce qui se passe                                                                                                                                                     | Compte PISTE nécessaire |
| --------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------- |
| `normal`        | Vraie API. Les 4 tâches réussissent, l'Excel part par mail aux destinataires.                                                                                       | Oui                     |
| `qualite`       | 13 fausses décisions dont 5 erronées. Les 5 sont rejetées avec leur motif (onglet Rejets), les 8 bonnes partent par mail.                                           | Non                     |
| `qualite_grave` | 7 fausses décisions dont 5 erronées (57 % de rejets). Le coupe-circuit arrête le run, rien n'est envoyé aux destinataires, un mail d'alerte part vers l'administrateur. | Non                     |
| `panne`         | L'adresse de l'API est fausse. Le healthcheck échoue, Airflow le relance 2 fois (environ 1 min 30), puis le mail d'alerte part vers l'administrateur.              | Oui                     |

Dans le scénario `panne`, ne pas interrompre la commande avec `Ctrl+C` : il faut attendre la fin des relances pour que `mail_alerte` se déclenche. Le DAG se termine alors en `failed`, ce qui est normal.

### Démonstration du risque « fuite de données »

```
git check-ignore -v .env     # montre que .env est exclu par le .gitignore
git add .env                 # Git refuse d'ajouter le fichier
git ls-files                 # le .env n'apparaît pas dans les fichiers suivis
```

Dans l'interface Airflow, menu **Admin** puis **Connections**, la connexion `smtp_default` affiche le mot de passe masqué.

Attention : la commande `airflow connections get smtp_default` affiche au contraire le mot de passe **en clair** (dans `get_uri`). Ne pas l'utiliser en démonstration, et pour vérifier seulement que la connexion existe : `airflow connections get smtp_default > /dev/null && echo OK`.

## Tests

```
python -m pytest -v
```

Les 10 tests vérifient les règles qualité (identifiant, dates, juridiction, code NAC, doublons, coupe-circuit) sans appeler l'API.

## Dépannage

| Symptôme                                           | Cause probable                                                                                                           |
| -------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `healthcheck` échoue avec `400` sur `/oauth/token` | `PISTE_CLIENT_ID` ou `PISTE_CLIENT_SECRET` vide, faux, ou ancienne valeur encore en mémoire : redémarrer Airflow.         |
| `healthcheck` échoue avec `403`                    | PISTE refuse l'IP (GitHub Codespaces) : lancer le projet sur un ordinateur personnel.                                    |
| `envoi_mail` échoue avec `535`                     | Mot de passe ou identifiant SMTP incorrect, ou accès IMAP/POP non activé sur le portail SEL.                             |
| `envoi_mail` réussit mais aucun mail                | Vérifier les indésirables, attendre quelques minutes, contrôler `MAIL_DESTINATAIRE` dans le `.env`.                      |
| `mail_alerte` n'arrive pas dans `panne`            | La commande a été interrompue avant la fin des relances, ou `MAIL_ADMIN` est vide (l'alerte part alors aux destinataires). |