"""Tests des contrôles qualité (risque Format / Qualité).

Lancer avec . python3 -m pytest -v
Ces tests n'appellent pas l'API, ils testent seulement les fonctions.
"""
import pandas as pd
import pytest

from projet import date_valide, domaine, motif_rejet, nac_valide, transform


@pytest.fixture
def bonne_decision():
    """Une décision correcte, réutilisée dans plusieurs tests."""
    return {"id": "x1", "decision_date": "2026-11-03", "jurisdiction": "ca",
            "location": "ca_poitiers", "chamber": "Chambre Sociale",
            "nac": "80J", "number": "24/00001", "solution": "other"}


def test_bonne_decision_acceptee(bonne_decision):
    assert motif_rejet(bonne_decision) == ""


def test_identifiant_manquant(bonne_decision):
    bonne_decision["id"] = ""
    assert motif_rejet(bonne_decision) == "Identifiant manquant"


def test_date_au_mauvais_format():
    assert date_valide("03/11/2026") is False


def test_date_dans_le_futur():
    assert date_valide("2099-01-01") is False


def test_mauvaise_juridiction(bonne_decision):
    bonne_decision["location"] = "ca_bordeaux"
    assert motif_rejet(bonne_decision) == "Mauvaise juridiction"


def test_code_nac():
    assert nac_valide("80J") is True
    assert nac_valide("8J") is False
    assert nac_valide("") is False


def test_domaine():
    assert domaine("80J") == "Relations du travail et protection sociale"
    assert domaine("50D") == "Droit des contrats"


def test_doublon_rejete(bonne_decision):
    df = pd.DataFrame([bonne_decision, bonne_decision, dict(bonne_decision, id="x2")])
    bonnes, rejets = transform(df)
    assert len(bonnes) == 2
    assert rejets.iloc[0]["motif_rejet"] == "Doublon"


def test_trop_de_rejets_arrete_le_pipeline(bonne_decision):
    df = pd.DataFrame([dict(bonne_decision, id="")] * 3 + [bonne_decision])
    with pytest.raises(ValueError):
        transform(df)


def test_aucune_donnee_arrete_le_pipeline():
    with pytest.raises(ValueError):
        transform(pd.DataFrame())
