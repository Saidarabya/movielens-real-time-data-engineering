"""Teste le dashboard en l'executant vraiment (Streamlit AppTest) sur un export de demonstration.

    python scripts/make_demo_gold.py --export-dir /tmp/exp --report-dir /tmp/rep
    EXPORT_DIR=/tmp/exp REPORT_DIR=/tmp/rep python -m pytest tests/test_dashboard.py -q
"""
import os
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

APP = str(Path(__file__).resolve().parent.parent / "dashboard" / "app.py")
pytestmark = pytest.mark.skipif(not os.getenv("EXPORT_DIR"), reason="EXPORT_DIR non defini (export de demo requis)")


def fresh():
    at = AppTest.from_file(APP, default_timeout=60)
    at.run()
    return at


def test_page_recommandations():
    at = fresh()
    assert not at.exception, at.exception
    assert at.title[0].value == "Recommandations de films"
    assert len(at.dataframe) >= 1 and len(at.dataframe[0].value) == 10  # top 10 affiche


def test_toutes_les_pages_et_humeurs():
    at = fresh()
    for page in ("Films", "Modèle & pipeline", "Recommandations"):
        at.sidebar.radio[0].set_value(page).run()
        assert not at.exception, (page, at.exception)
    at.pills[0].set_value("Frisson").run()
    assert not at.exception, at.exception
    reco = at.dataframe[0].value
    assert list(reco["rang"]) == list(range(1, 11))


def test_utilisateur_inconnu_ne_plante_pas():
    at = fresh()
    at.number_input[0].set_value(at.number_input[0].max).run()
    assert not at.exception, at.exception


def button(at, label):
    return next(b for b in list(at.button) + list(at.sidebar.button) if label in b.label)


def test_bouton_hasard():
    at = fresh()
    button(at, "Au hasard").click().run()
    assert not at.exception, at.exception


def test_bouton_recharger_donne_un_retour():
    at = fresh()
    button(at, "Recharger").click().run()
    assert not at.exception, at.exception
    assert any("à jour" in t.value for t in at.toast), [t.value for t in at.toast]  # aucun nouvel export


def test_bouton_recharger_detecte_un_nouvel_export(tmp_path, monkeypatch):
    import json, shutil
    export = Path(os.environ["EXPORT_DIR"])
    at = fresh()
    old = (export / "LATEST").read_text().strip()
    new = old[:-1] + ("0" if old[-1] != "0" else "1")
    shutil.copytree(export / old, export / new)
    meta = json.loads((export / new / "_meta.json").read_text())
    (export / new / "_meta.json").write_text(json.dumps({**meta, "run_id": new}))
    (export / "LATEST").write_text(new)
    try:
        button(at, "Recharger").click().run()
        assert not at.exception, at.exception
        assert any(new in t.value for t in at.toast), [t.value for t in at.toast]
    finally:
        (export / "LATEST").write_text(old)
        shutil.rmtree(export / new)
