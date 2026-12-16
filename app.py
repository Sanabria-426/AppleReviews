import json
import os
import re
import unicodedata

import boto3
import pandas as pd
import streamlit as st
from botocore.exceptions import BotoCoreError, ClientError

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
BUCKET_PROCESSED = "avis-apple-store-processed"
APPS = {
    "spotify": {"label": "Spotify", "couleur": "#1D9E75"},
    "deezer": {"label": "Deezer", "couleur": "#7F77DD"},
}
MIN_AVIS_VERSION = 10   # versions avec moins d'avis ignorées
MIN_AVIS_SEMAINE = 5    # semaines avec moins d'avis ignorées

# Thèmes détectés par mots-clés (texte mis en minuscules et sans accents)
THEMES = {
    "Publicités": r"\bpubs?\b|publicit|\bannonces?\b",
    "Prix / abonnement": r"\bprix\b|\bchere?\b|abonnement|premium|\bpay|tarif|€|\beuros?\b",
    "Bugs / plantages": r"\bbugs?\b|\bbeug|\bplant|crash|freez|\bne (?:marche|fonctionne)|\berreurs?\b|se coupe|\blent",
    "Catalogue / musique": r"catalogue|\bartistes?\b|\balbums?\b|playlist|\bmorceaux?\b|\bchansons?\b|recommand|podcast",
    "Interface": r"interface|ergonom|\bdesign\b|\bmenus?\b|\bboutons?\b|navigation",
    "Hors-ligne": r"hors[ -]?ligne|telecharg|offline",
    "Qualité audio": r"qualite (?:du )?son|qualite audio|\bson\b|\baudio\b|\bflac\b|hi-?fi",
}

st.set_page_config(page_title="Avis Spotify vs Deezer", page_icon="🎧", layout="wide")


# ---------------------------------------------------------------------------
# Chargement des données
# ---------------------------------------------------------------------------
@st.cache_resource
def client_s3():
    return boto3.client("s3")


FICHIER_AVIS = "avis_uniques.json"
FICHIER_RESUME = "resume.json"

# Noms de champs possibles dans avis_uniques.json (le premier trouvé est utilisé)
CHAMPS = {
    "app": ["app", "application", "appli", "app_name", "source"],
    "review_id": ["review_id", "id", "reviewId", "id_avis"],
    "note": ["note", "rating", "score", "im:rating", "stars"],
    "titre": ["titre", "title"],
    "texte": ["texte", "content", "text", "review", "avis", "commentaire"],
    "date": ["date", "updated", "date_avis", "at", "created_at"],
    "version_app": ["version_app", "version", "im:version", "app_version"],
    "themes": ["themes"],
    "sentiment": ["sentiment"],
    "lot": ["premier_lot", "fichier", "lot"],
}

# Libellés des thèmes calculés par la Lambda
LIBELLES_THEMES = {
    "publicite": "Publicités",
    "prix_abonnement": "Prix / abonnement",
    "bugs_plantages": "Bugs / plantages",
    "mise_a_jour_interface": "Mise à jour / interface",
    "recommandations_playlists": "Recommandations / playlists",
    "hors_ligne_telechargement": "Hors-ligne",
    "connexion_compte": "Connexion / compte",
    "qualite_audio": "Qualité audio",
    "podcasts": "Podcasts",
    "paroles": "Paroles",
}


@st.cache_data(ttl=60)
def lire_json(cle):
    """Lit un fichier du bucket processed (ou un fichier local pour tester).
    Renvoie (contenu, date de dernière modification)."""
    if os.path.exists(cle):  # mode test en local
        with open(cle, encoding="utf-8") as f:
            return json.load(f), None
    try:
        obj = client_s3().get_object(Bucket=BUCKET_PROCESSED, Key=cle)
        return json.loads(obj["Body"].read()), obj["LastModified"]
    except (ClientError, BotoCoreError):
        return None, None


def valeur(v):
    """Les avis Apple bruts ont la forme {"label": ...} : on récupère la valeur."""
    return v.get("label") if isinstance(v, dict) else v


def extraire_liste(contenu):
    """avis_uniques.json peut être une liste, ou un dict qui contient la liste
    (directement, ou une liste par appli : {"spotify": [...], "deezer": [...]})."""
    if isinstance(contenu, list):
        return contenu
    if isinstance(contenu, dict):
        par_app = {k: v for k, v in contenu.items() if isinstance(v, list)}
        if par_app and all(normaliser(k) in APPS for k in par_app):
            return [{**a, "app": k} for k, liste in par_app.items() for a in liste]
        if par_app:
            return max(par_app.values(), key=len)
    return []


def deviner_app(app, lot):
    """Nom de l'appli : champ app, sinon cherché dans le nom du fichier d'origine
    (la Lambda met "inconnue" quand le fichier n'est pas rangé dans un dossier spotify/ ou deezer/)."""
    for source in (app, lot):
        texte = normaliser(source or "")
        for cle, infos in APPS.items():
            if cle in texte:
                return infos["label"]
    return None


def normaliser_avis(brut):
    lignes = []
    for a in extraire_liste(brut):
        ligne = {}
        for champ, candidats in CHAMPS.items():
            ligne[champ] = next((valeur(a[c]) for c in candidats if c in a), None)
        lignes.append(ligne)
    df = pd.DataFrame(lignes, columns=list(CHAMPS))
    df["app"] = [deviner_app(a, lot) for a, lot in zip(df["app"], df["lot"])]
    df["note"] = pd.to_numeric(df["note"], errors="coerce")
    df["date"] = pd.to_datetime(df["date"], utc=True, errors="coerce").dt.tz_localize(None)
    return df.dropna(subset=["app", "note"]).astype({"note": int})


def normaliser(texte):
    texte = unicodedata.normalize("NFKD", str(texte).lower())
    return "".join(c for c in texte if not unicodedata.combining(c))


def detecter_themes(texte):
    texte = normaliser(texte)
    return [theme for theme, motif in THEMES.items() if re.search(motif, texte)]


def fr(nombre, decimales=2):
    return f"{nombre:.{decimales}f}".replace(".", ",")


def couleurs(colonnes):
    return [APPS[a]["couleur"] for a in APPS if APPS[a]["label"] in colonnes]


# ---------------------------------------------------------------------------
# En-tête
# ---------------------------------------------------------------------------
col_titre, col_bouton = st.columns([5, 1])
col_titre.title("Avis App Store : Spotify vs Deezer")
col_titre.caption("Source : avis App Store France · résultats lus dans S3 (processed)")
if col_bouton.button("🔄 Rafraîchir", use_container_width=True):
    st.cache_data.clear()

brut, maj = lire_json(FICHIER_AVIS)
resume, _ = lire_json(FICHIER_RESUME)

if brut is None:
    st.info(f"Pas encore de {FICHIER_AVIS} dans le bucket processed. Lancez une collecte.")
    st.stop()

avis = normaliser_avis(brut)
if avis.empty:
    st.error(f"Impossible de lire les avis de {FICHIER_AVIS} : champ appli ou note introuvable.")
    exemple = brut[:2] if isinstance(brut, list) else brut
    st.json(exemple, expanded=False)
    st.stop()

if avis["themes"].apply(lambda t: isinstance(t, list)).any():
    # Thèmes déjà calculés par la Lambda : on garde les siens pour rester cohérent avec resume.json
    avis["themes"] = avis["themes"].apply(
        lambda t: [LIBELLES_THEMES.get(x, x) for x in t] if isinstance(t, list) else [])
else:
    avis["themes"] = (avis["titre"].fillna("") + " " + avis["texte"].fillna("")).apply(detecter_themes)
dispo = {app: d for app, d in APPS.items() if (avis["app"] == d["label"]).any()}
moyennes = avis.groupby("app")["note"].mean()

if maj is not None:
    maj_txt = maj.astimezone().strftime("%d/%m/%Y %H:%M:%S")
    st.caption(f"Dernier traitement par la Lambda : {maj_txt}")

with st.expander("Résumé calculé par la Lambda (resume.json)"):
    if resume is None:
        st.write("resume.json introuvable")
    else:
        st.json(resume)

# ---------------------------------------------------------------------------
# 1. Indicateurs clés
# ---------------------------------------------------------------------------
for col, app in zip(st.columns(len(APPS)), APPS):
    label = APPS[app]["label"]
    with col:
        with st.container(border=True):
            st.subheader(label)
            if app not in dispo:
                st.info("Pas encore d'avis pour cette appli")
                continue
            sous = avis[avis["app"] == label]
            positifs = (sous["note"] >= 4).mean()
            negatifs = (sous["note"] <= 2).mean()
            moyenne = moyennes[label]

            autres = [APPS[a]["label"] for a in dispo if a != app]
            delta = None
            if autres:
                ecart = moyenne - moyennes[autres[0]]
                delta = f"{'+' if ecart >= 0 else ''}{fr(ecart)} vs {autres[0]}"

            c1, c2 = st.columns(2)
            nb_uniques = sous["review_id"].nunique() if sous["review_id"].notna().any() else len(sous)
            c1.metric("Avis uniques", nb_uniques)
            c2.metric("Note moyenne", f"{fr(moyenne)} / 5", delta=delta)
            c3, c4 = st.columns(2)
            c3.metric("Avis positifs (4-5★)", f"{positifs:.0%}")
            c4.metric("Avis négatifs (1-2★)", f"{negatifs:.0%}")

# ---------------------------------------------------------------------------
# 2. Répartition des notes et thèmes
# ---------------------------------------------------------------------------
gauche, droite = st.columns(2)

with gauche:
    st.subheader("Répartition des notes")
    st.caption("Part des avis de chaque appli, en %")
    rep = (
        avis.groupby("app")["note"].value_counts(normalize=True).mul(100).round(1)
        .unstack(0).reindex(range(1, 6)).fillna(0)
    )
    rep.index = [f"{n}★" for n in rep.index]
    st.bar_chart(rep, stack=False, color=couleurs(rep.columns), y_label="% des avis")

with droite:
    st.subheader("Thèmes mentionnés")
    st.caption("Part des avis qui abordent chaque thème, en %")
    themes = avis.explode("themes").dropna(subset=["themes"])
    nb_par_app = avis["app"].value_counts()
    part = (
        themes.groupby(["themes", "app"]).size().div(nb_par_app, level="app")
        .mul(100).round(1).unstack("app").fillna(0)
    )
    if part.empty:
        st.info("Aucun thème détecté")
    else:
        st.bar_chart(part, stack=False, horizontal=True, color=couleurs(part.columns),
                     x_label="% des avis", y_label="")

if not themes.empty:
    with st.expander("Note moyenne quand le thème est mentionné"):
        note_theme = themes.groupby(["themes", "app"])["note"].mean().round(2).unstack("app")
        st.dataframe(note_theme, column_config={
            c: st.column_config.NumberColumn(c, format="%.2f ★") for c in note_theme.columns
        })

# ---------------------------------------------------------------------------
# 3. Évolution et versions
# ---------------------------------------------------------------------------
gauche, droite = st.columns(2)

with gauche:
    st.subheader("Note moyenne par semaine")
    avis["semaine"] = avis["date"].dt.to_period("W").dt.start_time
    hebdo = avis.groupby(["semaine", "app"])["note"].agg(["mean", "size"]).reset_index()
    hebdo = hebdo[hebdo["size"] >= MIN_AVIS_SEMAINE]
    courbe = hebdo.pivot(index="semaine", columns="app", values="mean").round(2)
    if courbe.empty:
        st.info("Pas assez d'avis par semaine")
    else:
        st.line_chart(courbe, color=couleurs(courbe.columns), y_label="Note moyenne")

with droite:
    st.subheader("Note moyenne par version")
    st.caption(f"Versions avec au moins {MIN_AVIS_VERSION} avis")
    versions = (
        avis.dropna(subset=["version_app"])
        .groupby(["app", "version_app"])
        .agg(note=("note", "mean"), nb=("note", "size"), debut=("date", "min"))
        .reset_index()
    )
    versions = versions[versions["nb"] >= MIN_AVIS_VERSION].sort_values(["app", "debut"])
    if versions.empty:
        st.info("Pas assez d'avis par version")
    else:
        versions["libelle"] = versions["app"] + " " + versions["version_app"].astype(str)
        par_version = versions.pivot(index="libelle", columns="app", values="note").round(2)
        par_version = par_version.reindex(versions["libelle"])
        st.bar_chart(par_version, horizontal=True, stack=False,
                     color=couleurs(par_version.columns), x_label="Note moyenne", y_label="")

# ---------------------------------------------------------------------------
# 4. Tableau des avis
# ---------------------------------------------------------------------------
st.subheader("Avis")
f1, f2, f3, f4 = st.columns(4)
choix_app = f1.multiselect("Application", sorted(avis["app"].unique()),
                           default=sorted(avis["app"].unique()))
choix_note = f2.multiselect("Note", [1, 2, 3, 4, 5], default=[1, 2, 3, 4, 5])
choix_theme = f3.selectbox("Thème", ["Tous"] + sorted({t for ts in avis["themes"] for t in ts}))
recherche = f4.text_input("Rechercher un mot")

filtre = avis[avis["app"].isin(choix_app) & avis["note"].isin(choix_note)]
if choix_theme != "Tous":
    filtre = filtre[filtre["themes"].apply(lambda t: choix_theme in t)]
if recherche:
    mot = normaliser(recherche)
    contenu = (filtre["titre"].fillna("") + " " + filtre["texte"].fillna("")).apply(normaliser)
    filtre = filtre[contenu.str.contains(mot, regex=False)]

st.caption(f"{len(filtre)} avis affichés")
tableau = filtre.sort_values("date", ascending=False).assign(
    themes=lambda df: df["themes"].apply(", ".join)
)[["app", "date", "note", "sentiment", "themes", "titre", "texte", "version_app"]]
st.dataframe(
    tableau,
    hide_index=True,
    column_config={
        "app": "Appli",
        "date": st.column_config.DatetimeColumn("Date", format="DD/MM/YYYY"),
        "note": st.column_config.NumberColumn("Note", format="%d ★"),
        "sentiment": "Sentiment",
        "themes": "Thèmes",
        "titre": "Titre",
        "texte": st.column_config.TextColumn("Avis", width="large"),
        "version_app": "Version",
    },
)
