"""Dashboard MovieLens : recommandations par utilisateur, statistiques des films, etat du pipeline.

Lit uniquement l'export publie par le pipeline (voir data.py). Lancer :
    streamlit run dashboard/app.py
"""
import html
import re
from datetime import datetime
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

import data

TEAL, AMBER, NAVY, RED, GREEN = "#0E6E7E", "#D99A1E", "#1B2540", "#B3412E", "#2F7D4F"
MOOD_LABELS = {"joyeux": "Joyeux", "detente": "Détente", "aventure": "Aventure",
               "emotion": "Émotion", "frisson": "Frisson", "curiosite": "Curiosité"}
ALL_MOODS = "Toutes humeurs"
STALE_AFTER_H = 36  # le DAG tourne chaque nuit : au-dela, l'export est considere en retard
WATCH_EVERY = "30s"  # frequence de detection automatique d'un nouvel export
PAGES = {
    "Recommandations": ("🎯", "Recommandations de films", "Le top 10 personnalisé de chaque utilisateur, filtrable selon l'humeur du moment."),
    "Films": ("🎬", "Catalogue et statistiques", "Ce que le public regarde et note : palmarès, genres, répartition des notes."),
    "Modèle & pipeline": ("⚙️", "Modèle & pipeline", "Qualité du modèle ALS, contrôles de données et exécutions Airflow."),
}

st.set_page_config(page_title="MovieLens · Recommandations", page_icon="🎞️", layout="wide")
st.markdown(f"<style>{(Path(__file__).parent / 'style.css').read_text(encoding='utf-8')}</style>", unsafe_allow_html=True)


def style(fig, height=340):
    fig.update_layout(height=height, margin=dict(l=0, r=0, t=36, b=0), paper_bgcolor="rgba(0,0,0,0)",
                      plot_bgcolor="rgba(0,0,0,0)", font=dict(color=NAVY), colorway=[TEAL, AMBER, NAVY],
                      title_font_size=15, hoverlabel=dict(bgcolor="white", font_size=13))
    fig.update_xaxes(gridcolor="rgba(27,37,64,.08)", zeroline=False)
    fig.update_yaxes(gridcolor="rgba(27,37,64,.08)", zeroline=False)
    return fig


def fmt_int(n) -> str:
    return f"{int(n):,}".replace(",", " ")


def reco_cards(df: pd.DataFrame):
    """Top 10 sous forme de cartes (rang, titre, genres, barre de score)."""
    cards = []
    for r in df.to_dict("records"):
        m = re.match(r"^(.*?)\s*\((\d{4})\)$", r["title"])
        name, year = (m.group(1), m.group(2)) if m else (r["title"], "")
        chips = "".join(f'<span class="chip">{html.escape(g)}</span>' for g in str(r["genres"]).split("|"))
        if r.get("mood_match") is not None:
            chips += f'<span class="chip match">Humeur {float(r["mood_match"]) * 100:.0f}%</span>'
        pct = max(0.0, min(100.0, float(r["als_score"]) / 6 * 100))
        yr = f'<span class="year">{year}</span>' if year else ""
        cards.append(
            f'<div class="reco"><div class="rank{" top" if r["rang"] == 1 else ""}">{int(r["rang"])}</div>'
            f'<div class="reco-body"><div class="reco-title" title="{html.escape(r["title"])}">{html.escape(name)}{yr}</div>'
            f'<div class="chips">{chips}</div><div class="bar"><span style="width:{pct:.0f}%"></span></div></div>'
            f'<div class="score">{float(r["als_score"]):.2f}<small>ALS</small></div></div>'
        )
    st.markdown(f'<div class="reco-grid">{"".join(cards)}</div>', unsafe_allow_html=True)


def reload_data():
    """Bouton « Recharger » : vide les caches, relit l'export et DIT ce qui s'est passe."""
    previous = st.session_state.get("run_id_seen")
    st.cache_data.clear()
    st.cache_resource.clear()
    current = data.latest_run()
    st.session_state.last_check = datetime.now()
    if current is None:
        st.session_state.flash = ("⚠️", "Aucun export trouvé dans le dossier surveillé.")
    elif current["run_id"] != previous:
        st.session_state.flash = ("✅", f"Nouvel export chargé : {current['run_id']}")
    else:
        st.session_state.flash = ("👍", "Données déjà à jour : aucun nouvel export depuis le dernier chargement.")


# ====================================================================== etat des donnees
run = data.latest_run()
st.session_state.setdefault("last_check", datetime.now())

if run is None:
    st.warning("Aucun export disponible pour le moment.")
    st.markdown(
        "Le dashboard lit les résultats publiés par le pipeline. Deux façons d'en obtenir :\n"
        "- **Pipeline réel** : dans Airflow, déclencher `dag_movielens_pipeline` (ou attendre 02h00).\n"
        "- **Démonstration** : `python scripts/make_demo_gold.py` (sans Hudi ni Kafka)."
    )
    st.caption(f"Dossier surveillé : {data.EXPORT_DIR}")
    st.button("Vérifier à nouveau", on_click=reload_data)
    st.stop()

P = run["path"]
st.session_state.run_id_seen = run["run_id"]
exported_at = datetime.fromisoformat(run["exported_at"])
age_h = (datetime.now() - exported_at).total_seconds() / 3600
quality = data.latest_quality_report()

# ---- barre laterale
@st.fragment(run_every=WATCH_EVERY)
def watch_exports(current_id: str):
    """Detecte seul un nouvel export publie par Airflow et recharge la page."""
    latest = data.latest_run()
    if latest and latest["run_id"] != current_id:
        reload_data()
        st.rerun()


with st.sidebar:
    st.markdown('<div class="brand"><div class="brand-logo">🎞️</div><div><div class="brand-name">MovieLens</div>'
                '<div class="brand-sub">Recommandations</div></div></div>', unsafe_allow_html=True)
    page = st.radio("Vue", list(PAGES), format_func=lambda p: f"{PAGES[p][0]}  {p}", label_visibility="collapsed")
    st.divider()
    is_demo = run.get("source") != "hudi"
    pill = ('<span class="pill demo">Démonstration</span>' if is_demo else
            '<span class="pill late">En retard</span>' if age_h > STALE_AFTER_H else '<span class="pill ok">À jour</span>')
    ago = "à l'instant" if age_h < 1 else f"il y a {age_h:.0f} h" if age_h < 48 else f"il y a {age_h / 24:.1f} jours"
    st.markdown(
        f'<div class="status">{pill}<div class="lbl">Dernier export</div><div class="val">{exported_at:%d/%m/%Y %H:%M}</div>'
        f'<div class="ago">{ago}</div><div class="src">Source : {"démonstration" if is_demo else "Hudi (Gold)"}<br>Export {html.escape(run["run_id"])}</div></div>',
        unsafe_allow_html=True)
    st.write("")
    st.button("↻  Recharger les données", width="stretch", on_click=reload_data)
    st.markdown(f'<div class="checked">Dernière vérification : {st.session_state.last_check:%H:%M:%S}</div>', unsafe_allow_html=True)
    watch_exports(run["run_id"])

# ---- retour du bouton « Recharger » (affiche apres le rechargement de la page)
if flash := st.session_state.pop("flash", None):
    st.toast(flash[1], icon=flash[0])

icon, title, subtitle = PAGES[page]
st.title(title)
st.markdown(f'<div class="subtitle">{subtitle}</div>', unsafe_allow_html=True)

# ---- bandeaux d'alerte (indicateurs de sante du pipeline)
if run.get("source") == "demo":
    st.info("Données de démonstration : générées par `make_demo_gold.py`, sans passer par Kafka, Hudi ni Airflow.")
if quality and not quality["passed"]:
    failed = [k for k, ok in quality["checks"].items() if not ok]
    st.error(f"Dernier contrôle qualité en échec : {', '.join(failed)}. Les chiffres affichés viennent du dernier export valide.")
if age_h > STALE_AFTER_H:
    st.warning(f"Les recommandations datent de {age_h / 24:.1f} jours : le pipeline quotidien n'a pas publié de nouvel export.")


# ====================================================================== page 1 : recommandations
def page_recommandations():
    bounds = data.query(P, "SELECT min(user_id) AS lo, max(user_id) AS hi, count(*) AS n FROM user_stats").iloc[0]
    if "user_id" not in st.session_state:
        st.session_state.user_id = int(bounds["lo"])

    def pick_random():
        st.session_state.user_id = data.random_user(P)

    c1, c2, _ = st.columns([1, 1, 3], vertical_alignment="bottom")
    c1.number_input("Utilisateur", min_value=int(bounds["lo"]), max_value=int(bounds["hi"]), step=1, key="user_id")
    c2.button("Au hasard", on_click=pick_random, width="stretch")
    moods_in_data = data.query(P, "SELECT DISTINCT mood FROM reco_par_mood ORDER BY mood")["mood"].tolist()
    options = [ALL_MOODS] + [MOOD_LABELS.get(m, m.capitalize()) for m in moods_in_data]
    choice = st.pills("Humeur du moment", options, default=ALL_MOODS, key="mood_choice") or ALL_MOODS

    uid = int(st.session_state.user_id)
    profile = data.query(P, "SELECT nb_ratings, avg_rating FROM user_stats WHERE user_id = ?", (uid,))
    if profile.empty:
        st.warning(f"Aucune note connue pour l'utilisateur {uid} : pas de recommandation personnalisée (démarrage à froid).")
        return

    st.subheader(f"Top 10 pour l'utilisateur {uid}")
    if choice == ALL_MOODS:
        reco = data.query(P, """
            SELECT title, genres, max(als_score) AS als_score
            FROM reco_par_mood WHERE user_id = ? GROUP BY movie_id, title, genres
            ORDER BY als_score DESC, title LIMIT 10""", (uid,))
        reco.insert(0, "rang", range(1, len(reco) + 1))
        cols = {"rang": st.column_config.NumberColumn("#", width="small"),
                "title": st.column_config.TextColumn("Film", width="large"),
                "genres": st.column_config.TextColumn("Genres", width="medium"),
                "als_score": st.column_config.ProgressColumn("Score ALS", min_value=0, max_value=6, format="%.2f")}
        st.caption("Films au score ALS le plus élevé, toutes humeurs confondues.")
    else:
        mood_key = {v: k for k, v in MOOD_LABELS.items()}.get(choice, choice.lower())
        reco = data.query(P, """
            SELECT rank AS rang, title, genres, als_score, mood_match
            FROM reco_par_mood WHERE user_id = ? AND mood = ? ORDER BY rank""", (uid, mood_key))
        cols = {"rang": st.column_config.NumberColumn("#", width="small"),
                "title": st.column_config.TextColumn("Film", width="large"),
                "genres": st.column_config.TextColumn("Genres", width="medium"),
                "als_score": st.column_config.ProgressColumn("Score ALS", min_value=0, max_value=6, format="%.2f"),
                "mood_match": st.column_config.ProgressColumn("Humeur", min_value=0, max_value=1, format="%.2f")}
        st.caption("Le score ALS prédit la note que l'utilisateur donnerait ; la colonne Humeur indique la part des genres du film qui correspondent à l'humeur choisie.")
    if reco.empty:
        st.info("Aucune recommandation pour cette humeur.")
    else:
        reco_cards(reco)
        with st.expander("Voir en tableau"):
            st.dataframe(reco, hide_index=True, width="stretch", column_config=cols, height=390)

    st.subheader("Profil de l'utilisateur")
    p1, p2, p3 = st.columns([1, 1.3, 1.6])
    with p1:
        st.metric("Notes données", fmt_int(profile.loc[0, "nb_ratings"]))
        st.metric("Note moyenne", f"{profile.loc[0, 'avg_rating']:.2f} / 5")
    with p2:
        genres = data.query(P, "SELECT genre, nb_ratings FROM user_genres WHERE user_id = ? ORDER BY rank", (uid,))
        if not genres.empty:
            fig = px.bar(genres.iloc[::-1], x="nb_ratings", y="genre", orientation="h", title="Genres les plus regardés")
            fig.update_traces(marker_color=TEAL)
            fig.update_layout(xaxis_title=None, yaxis_title=None)
            st.plotly_chart(style(fig, 230), width="stretch")
    with p3:
        st.caption("Ses films les mieux notés")
        top = data.query(P, "SELECT title AS film, rating AS note FROM user_top_rated WHERE user_id = ? ORDER BY rank", (uid,))
        st.dataframe(top, hide_index=True, width="stretch", height=215)


# ====================================================================== page 2 : films
def page_films():
    dist = data.query(P, "SELECT rating, nb_ratings FROM rating_distribution ORDER BY rating")
    total = int(dist["nb_ratings"].sum())
    mean = float((dist["rating"] * dist["nb_ratings"]).sum() / total)
    n_users = int(data.query(P, "SELECT count(*) AS n FROM user_stats").iloc[0, 0])
    n_movies = int(data.query(P, "SELECT count(*) AS n FROM movie_stats").iloc[0, 0])
    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Notes", fmt_int(total))
    k2.metric("Utilisateurs", fmt_int(n_users))
    k3.metric("Films", fmt_int(n_movies))
    k4.metric("Note moyenne", f"{mean:.2f} / 5")

    tab_top, tab_genres, tab_notes, tab_search = st.tabs(["Palmarès", "Genres", "Répartition des notes", "Chercher un film"])

    with tab_top:
        genres_all = sorted({g for s in data.query(P, "SELECT DISTINCT genres FROM films_populaires")["genres"] for g in s.split("|")})
        f1, f2 = st.columns([1, 2])
        n = f1.slider("Nombre de films", 5, 30, 15)
        g = f2.selectbox("Genre", ["Tous"] + genres_all)
        where, params = ("", ()) if g == "Tous" else ("WHERE list_contains(string_split(genres, '|'), ?)", (g,))
        top = data.query(P, f"""SELECT title, year, nb_ratings, avg_rating, bayes_score FROM films_populaires
                                {where} ORDER BY bayes_score DESC LIMIT {int(n)}""", params)
        fig = px.scatter(top.iloc[::-1], x="bayes_score", y="title", hover_data=["nb_ratings", "avg_rating"],
                         title="Films les mieux classés (moyenne pondérée par le nombre de notes)")
        fig.update_traces(marker=dict(color=TEAL, size=11))
        fig.update_layout(xaxis_title="Score pondéré (sur 5)", yaxis_title=None)
        st.plotly_chart(style(fig, 120 + 24 * len(top)), width="stretch")
        st.caption("Un film noté 5/5 par trois personnes ne passe pas devant un film noté 4,5/5 par des milliers : la moyenne est tirée vers la moyenne générale tant que le film a peu de notes.")

    with tab_genres:
        gs = data.query(P, "SELECT genre, nb_ratings, avg_rating, nb_movies FROM stats_genres WHERE genre <> '(no genres listed)' ORDER BY nb_ratings DESC")
        fig = px.bar(gs, x="genre", y="nb_ratings", color="avg_rating", color_continuous_scale=[[0, AMBER], [1, TEAL]],
                     hover_data=["nb_movies"], title="Volume de notes par genre, coloré par note moyenne")
        fig.update_layout(xaxis_title=None, yaxis_title="Notes", coloraxis_colorbar_title="Moyenne")
        st.plotly_chart(style(fig, 380), width="stretch")

    with tab_notes:
        a, b = st.columns(2)
        fig = px.bar(dist, x="rating", y="nb_ratings", title="Combien de fois chaque note est donnée")
        fig.update_traces(marker_color=TEAL)
        fig.update_layout(xaxis_title="Note", yaxis_title=None, xaxis=dict(tickmode="array", tickvals=dist["rating"]))
        a.plotly_chart(style(fig), width="stretch")
        yr = data.query(P, "SELECT year, nb_ratings, avg_rating FROM ratings_par_annee ORDER BY year")
        fig = go.Figure(go.Bar(x=yr["year"], y=yr["nb_ratings"], marker_color=TEAL, name="Notes"))
        fig.add_trace(go.Scatter(x=yr["year"], y=yr["avg_rating"], yaxis="y2", mode="lines+markers", name="Note moyenne", line=dict(color=AMBER)))
        fig.update_layout(title="Activité par année", yaxis2=dict(overlaying="y", side="right", range=[0, 5], showgrid=False),
                          legend=dict(orientation="h", y=-0.15))
        b.plotly_chart(style(fig), width="stretch")

    with tab_search:
        s1, s2 = st.columns([2, 1])
        text = s1.text_input("Titre contient", placeholder="matrix, toy story…")
        min_votes = s2.number_input("Notes minimum", 0, 100000, 10, step=10)
        sql = "SELECT title AS film, year AS annee, genres, nb_ratings AS notes, avg_rating AS moyenne FROM movie_stats WHERE nb_ratings >= ?"
        params = [int(min_votes)]
        if text.strip():
            sql += " AND lower(title) LIKE ?"
            params.append(f"%{text.strip().lower()}%")
        res = data.query(P, sql + " ORDER BY nb_ratings DESC LIMIT 200", tuple(params))
        st.dataframe(res, hide_index=True, width="stretch", height=380)
        st.caption(f"{len(res)} film(s) affiché(s) (200 maximum).")


# ====================================================================== page 3 : modele & pipeline
def page_pipeline():
    st.subheader("Qualité du modèle")
    hist = data.query(P, "SELECT run_id, value AS rmse FROM metriques_modele WHERE model = 'als' AND metric = 'rmse' ORDER BY run_ts, run_id")
    if hist.empty:
        st.info("Aucune RMSE enregistrée pour le moment.")
    else:
        hist["entrainement"] = pd.to_datetime(hist["run_id"], format="%Y%m%d%H%M%S", errors="coerce")
        last = hist.iloc[-1]
        k1, k2, k3 = st.columns(3)
        delta = None if len(hist) < 2 else f"{last['rmse'] - hist.iloc[-2]['rmse']:+.4f} vs précédent"
        k1.metric("RMSE actuelle", f"{last['rmse']:.4f}", delta, delta_color="inverse")
        k2.metric("Seuil d'alerte", f"{data.RMSE_MAX:.2f}")
        k3.metric("Entraînements enregistrés", len(hist))
        fig = go.Figure(go.Scatter(x=hist["entrainement"], y=hist["rmse"], mode="lines+markers", line=dict(color=TEAL), name="RMSE"))
        fig.add_hline(y=data.RMSE_MAX, line_dash="dash", line_color=AMBER, annotation_text="seuil")
        fig.update_layout(title="RMSE par entraînement (plus bas = meilleur)", yaxis_title="RMSE", xaxis_title=None)
        st.plotly_chart(style(fig, 280), width="stretch")
        params = data.query(P, """SELECT metric, value FROM metriques_modele
                                  WHERE run_id = ? AND metric IN ('rank','reg_param','max_iter','alpha','n_train','n_test')""", (last["run_id"],))
        if not params.empty:
            with st.expander("Paramètres du dernier entraînement"):
                st.dataframe(params.rename(columns={"metric": "paramètre", "value": "valeur"}), hide_index=True)

    st.subheader("Contrôle qualité des données")
    if quality is None:
        st.info("Aucun rapport de qualité trouvé dans le dossier des rapports.")
    else:
        (st.success if quality["passed"] else st.error)(f"Rapport {quality['run_id']} : {'tous les contrôles sont valides' if quality['passed'] else 'au moins un contrôle a échoué'}.")
        checks = pd.DataFrame({"contrôle": list(quality["checks"]), "résultat": ["OK" if v else "ÉCHEC" for v in quality["checks"].values()]})
        c1, c2 = st.columns([1.3, 1])
        c1.dataframe(checks, hide_index=True, width="stretch")
        with c2:
            st.metric("Notes contrôlées", fmt_int(quality["stats"]["n_ratings"]))
            for w in quality.get("warnings", []):
                st.caption(f"Avertissement : {w}")

    st.subheader("Alertes et exécutions")
    a, b = st.columns(2)
    alerts, runs = data.recent_alerts(), data.recent_runs()
    with a:
        st.caption("Dernières alertes Airflow")
        if alerts.empty:
            st.success("Aucune alerte enregistrée.")
        else:
            st.dataframe(alerts, hide_index=True, width="stretch")
    with b:
        st.caption("Dernières exécutions réussies")
        if runs.empty:
            st.info("Aucune exécution journalisée.")
        else:
            st.dataframe(runs, hide_index=True, width="stretch")


{"Recommandations": page_recommandations, "Films": page_films, "Modèle & pipeline": page_pipeline}[page]()
