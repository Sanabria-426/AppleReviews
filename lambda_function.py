"""
Lambda de traitement des avis App Store.

Declenchement : notification S3 (ObjectCreated) sur le bucket avis-apple-store-raw.
Cle attendue (facultatif) : [raw/]<app>/<pays>/<horodatage>.json
  ex. spotify/fr/20261126T101500.json

Entree acceptee :
  - reponse brute du flux RSS Apple (JSON avec feed.entry)
  - plusieurs reponses dans un meme fichier :
      * liste de flux            [{"feed": ...}, {"feed": ...}]
      * cle "feed" repetee       {"feed": ..., "feed": ...}
      * documents concatenes     {"feed": ...}{"feed": ...}  (ou un par ligne)
  - ou liste d'avis normalises [{id, note, titre, texte, ...}]

App et pays d'un avis :
  1. dossiers du chemin S3 ([raw/]<app>/<pays>/...) s'ils sont presents ;
  2. sinon, URL du flux Apple (.../fr/rss/customerreviews/.../id=324684580/...) :
     pays = "fr", app = nom donne par la variable APP_NAMES ('{"324684580": "spotify"}')
     ou "id324684580" a defaut.
  Les avis deja enregistres avec app "inconnue" / pays "inconnu" sont completes
  quand ils reapparaissent dans un fichier qui donne l'information.

Sorties dans avis-apple-store-processed :
  avis_uniques.json : tous les avis uniques enrichis (sert aussi d'index de deduplication)
  resume.json       : statistiques globales lues par le tableau de bord

Droits : s3:GetObject sur raw, s3:GetObject/PutObject/ListBucket sur processed, CloudWatch Logs.
"""
import hashlib
import json
import logging
import os
import re
import time
import unicodedata
from collections import Counter
from datetime import datetime, timezone
from urllib.parse import unquote_plus

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

s3 = boto3.client("s3")

BUCKET_PROCESSED = os.environ.get("BUCKET_PROCESSED", "avis-apple-store-processed")
CLE_INDEX = os.environ.get("INDEX_KEY", "avis_uniques.json")
CLE_RESUME = os.environ.get("SUMMARY_KEY", "resume.json")
PREFIXES_IGNORES = ("raw", "avis")
APP_INCONNUE, PAYS_INCONNU = "inconnue", "inconnu"


def _charger_noms_apps():
    """APP_NAMES = '{"324684580": "spotify"}' : nom lisible pour un id App Store."""
    try:
        return {str(k): str(v) for k, v in json.loads(os.environ.get("APP_NAMES", "{}")).items()}
    except (ValueError, AttributeError):
        logging.getLogger().warning("APP_NAMES n'est pas un objet JSON valide : ignore")
        return {}


NOMS_APPS = _charger_noms_apps()
RE_URL_FLUX = re.compile(r"itunes\.apple\.com/([a-z]{2})/rss/customerreviews/(?:.*?/)?id=(\d+)", re.I)
RE_URL_AVIS = re.compile(r"itunes\.apple\.com/([a-z]{2})/review\?id=(\d+)", re.I)

# --------------------------------------------------------------------------
# Lexiques (francais + quelques mots anglais frequents dans les avis)
# --------------------------------------------------------------------------
MOTS_POSITIFS = {
    "genial", "super", "parfait", "parfaite", "excellent", "excellente", "top",
    "adore", "aime", "bien", "bonne", "bon", "pratique", "merci", "incroyable",
    "meilleur", "meilleure", "facile", "fluide", "intuitif", "intuitive", "efficace",
    "recommande", "satisfait", "satisfaite", "magnifique", "agreable", "indispensable",
    "great", "love", "awesome", "perfect", "best", "amazing", "good",
}
MOTS_NEGATIFS = {
    "pub", "pubs", "publicités", "bug", "bugs", "beug", "beugs", "bugge", "plante", "crash", "crashe", "nul", "nulle",
    "horrible", "catastrophe", "catastrophique", "lent", "lente", "impossible", "decu",
    "decue", "decevant", "decevante", "pire", "arnaque", "probleme", "problemes",
    "inutilisable", "desinstalle", "desinstaller", "remboursement", "insupportable",
    "honteux", "honte", "abusif", "dommage", "deteste", "marche", "fonctionne", "cher", "chere",
    "bad", "worst", "terrible", "awful", "useless", "hate", "broken",
}
MOTS_NEUTRES_SAUF_NEGATION = {"marche", "fonctionne"}
INVERSES_PAR_NEGATION = {"probleme", "problemes", "bug", "bugs", "beug", "pub", "lent"}
NEGATIONS = {"pas", "plus", "jamais", "rien", "aucun", "aucune", "ni", "not", "never", "no"}

THEMES = {
    "publicite": ["pub", "pubs", "publicit", "annonce", "ads"],
    "prix_abonnement": ["prix", "cher", "abonnement", "premium", "payer", "payant", "tarif", "euros", "€"],
    "bugs_plantages": ["bug", "beug", "plante", "crash", "freeze", "bloque", "ferme tout seul"],
    "mise_a_jour_interface": ["mise a jour", "maj", "update", "interface", "design", "nouvelle version"],
    "recommandations_playlists": ["playlist", "recommand", "algorithme", "decouv", "flow", "mix"],
    "hors_ligne_telechargement": ["hors ligne", "hors-ligne", "telecharg", "offline"],
    "connexion_compte": ["connexion", "connecter", "compte", "mot de passe", "identifi", "deconnect"],
    "qualite_audio": ["qualite", "son ", "audio", "hifi", "lossless", "volume"],
    "podcasts": ["podcast"],
    "paroles": ["parole", "lyrics"],
}


def sans_accents(texte):
    texte = unicodedata.normalize("NFD", texte or "")
    return "".join(c for c in texte if unicodedata.category(c) != "Mn").lower()


# --------------------------------------------------------------------------
# Decodage JSON tolerant (cles repetees, documents concatenes)
# --------------------------------------------------------------------------
class _Doublons(list):
    """Valeurs d'une cle repetee dans un meme objet JSON (json.loads n'en garderait qu'une)."""


def _conserver_doublons(paires):
    d = {}
    for k, v in paires:
        if k in d:
            if not isinstance(d[k], _Doublons):
                d[k] = _Doublons([d[k]])
            d[k].append(v)
        else:
            d[k] = v
    return d


def _en_liste(valeur):
    if valeur is None:
        return []
    return valeur if isinstance(valeur, list) else [valeur]


def lire_documents(corps):
    """Decode un ou plusieurs documents JSON concatenes (JSON Lines compris)."""
    texte = corps.decode("utf-8-sig") if isinstance(corps, bytes) else corps
    decodeur = json.JSONDecoder(object_pairs_hook=_conserver_doublons)
    documents, i, n = [], 0, len(texte)
    while True:
        while i < n and texte[i].isspace():
            i += 1
        if i >= n:
            break
        doc, i = decodeur.raw_decode(texte, i)
        documents.append(doc)
    if not documents:
        raise ValueError("Fichier vide")
    return documents


# --------------------------------------------------------------------------
# Lecture, normalisation et nettoyage
# --------------------------------------------------------------------------
def _label(entree, cle):
    valeur = entree.get(cle, {})
    if isinstance(valeur, _Doublons):  # cle repetee : on garde la derniere, comme json.loads
        valeur = valeur[-1]
    if isinstance(valeur, dict):
        return valeur.get("label")
    return valeur


def _entrees(donnees):
    """(feed, entree) pour toutes les entrees de tous les feed d'un document."""
    for feed in _en_liste(donnees.get("feed")):
        if not isinstance(feed, dict):
            continue
        for bloc in _en_liste(feed.get("entry")):
            # bloc = une entree, ou une liste d'entrees si la cle "entry" etait repetee
            for e in (bloc if isinstance(bloc, list) else [bloc]):
                if isinstance(e, dict):
                    yield feed, e


def _urls(objet):
    """Toutes les URL d'un feed ou d'une entree (id.label et link[].attributes.href)."""
    urls = [_label(objet, "id")]
    for lien in _en_liste(objet.get("link")):
        for l in (lien if isinstance(lien, list) else [lien]):
            if isinstance(l, dict):
                urls.append((l.get("attributes") or {}).get("href"))
    return [u for u in urls if isinstance(u, str)]


def source_depuis_flux(objet, motif=RE_URL_FLUX):
    """(pays, id_app) lus dans les URL Apple d'un feed ou d'une entree, sinon (None, None)."""
    for url in _urls(objet):
        m = motif.search(url)
        if m:
            return m.group(1).lower(), m.group(2)
    return None, None


def normaliser_flux_apple(donnees):
    avis = []
    sources = {}  # id(feed) -> (pays, id_app), calcule une fois par feed
    for feed, e in _entrees(donnees):
        note = _label(e, "im:rating")
        if note is None:  # entree de description de l'app, pas un avis
            continue
        if id(feed) not in sources:
            sources[id(feed)] = source_depuis_flux(feed)
        pays_src, id_app = sources[id(feed)]
        if not id_app:  # repli : lien "related" de l'avis (.../fr/review?id=324684580)
            pays_src, id_app = source_depuis_flux(e, RE_URL_AVIS)
        auteur = e.get("author", {})
        if isinstance(auteur, _Doublons):
            auteur = auteur[-1]
        avis.append({
            "app_id": id_app,
            "pays_source": pays_src,
            "id": _label(e, "id"),
            "auteur": _label(auteur, "name") if isinstance(auteur, dict) else None,
            "note": note,
            "titre": _label(e, "title") or "",
            "texte": _label(e, "content") or "",
            "version": _label(e, "im:version"),
            "date": _label(e, "updated"),
            "votes": _label(e, "im:voteCount") or 0,
        })
    return avis


def charger_avis(documents):
    """Accepte la liste de documents renvoyee par lire_documents."""
    avis = []
    for doc in documents:
        for element in (doc if isinstance(doc, list) else [doc]):
            if isinstance(element, dict) and "feed" in element:
                avis.extend(normaliser_flux_apple(element))
            elif isinstance(element, dict):
                avis.append(element)
            else:
                raise ValueError("Format de fichier non reconnu (ni flux Apple, ni liste d'avis)")
    return avis


def _espaces(valeur):
    return re.sub(r"\s+", " ", str(valeur or "")).strip()


def nettoyer(avis):
    """Renvoie l'avis nettoye, ou None s'il est inutilisable (note absente ou hors 1-5)."""
    try:
        note = int(float(avis.get("note")))
    except (TypeError, ValueError):
        return None
    if note < 1 or note > 5:
        return None
    try:
        votes = int(avis.get("votes") or 0)
    except (TypeError, ValueError):
        votes = 0
    return {
        "id": avis.get("id"),
        "auteur": _espaces(avis.get("auteur")),
        "note": note,
        "titre": _espaces(avis.get("titre")),
        "texte": _espaces(avis.get("texte")),
        "version": _espaces(avis.get("version")) or None,
        "date": avis.get("date"),
        "votes": votes,
        "app_id": _espaces(avis.get("app_id")) or None,
        "pays_source": (_espaces(avis.get("pays_source")) or "").lower() or None,
    }


def identifiant(avis):
    """Identifiant stable : id Apple s'il existe, sinon hash du contenu."""
    if avis.get("id"):
        return str(avis["id"])
    base = "|".join([
        sans_accents(avis.get("auteur", "")),
        str(avis.get("date") or ""),
        sans_accents(avis.get("titre", "")),
        sans_accents(avis.get("texte", "")),
    ])
    return "h-" + hashlib.sha1(base.encode("utf-8")).hexdigest()


def infos_depuis_cle(cle):
    """[raw/]spotify/fr/20261126T101500.json -> ('spotify', 'fr', '20261126T101500')"""
    morceaux = [m for m in cle.split("/") if m]
    if morceaux and morceaux[0] in PREFIXES_IGNORES:
        morceaux = morceaux[1:]
    nom = morceaux[-1].rsplit(".", 1)[0] if morceaux else "inconnu"
    dossiers = morceaux[:-1]
    app = dossiers[0] if len(dossiers) >= 1 else APP_INCONNUE
    pays = dossiers[1] if len(dossiers) >= 2 else PAYS_INCONNU
    return app, pays, nom


def source_avis(avis, app_cle, pays_cle):
    """App et pays d'un avis : chemin S3 d'abord, sinon contenu du flux Apple.
    L'id App Store est traduit en nom via APP_NAMES, sinon garde sous la forme 'id<numero>'."""
    app = app_cle
    if app == APP_INCONNUE and avis.get("app_id"):
        app = NOMS_APPS.get(avis["app_id"], f"id{avis['app_id']}")
    pays = pays_cle if pays_cle != PAYS_INCONNU else (avis.get("pays_source") or PAYS_INCONNU)
    return app, pays


# --------------------------------------------------------------------------
# Analyse
# --------------------------------------------------------------------------
def score_texte(texte):
    mots = re.findall(r"[a-z0-9']+", sans_accents(texte))
    positifs = negatifs = 0
    for i, mot in enumerate(mots):
        mot = mot.split("'")[-1]
        nie = any(m.split("'")[-1] in NEGATIONS for m in mots[max(0, i - 3):i]) or \
              any(m in NEGATIONS for m in mots[i + 1:i + 2])
        if mot in MOTS_NEUTRES_SAUF_NEGATION:
            if nie:
                negatifs += 1
            continue
        if mot in MOTS_POSITIFS:
            if nie:
                negatifs += 1
            else:
                positifs += 1
        elif mot in MOTS_NEGATIFS:
            if nie and mot in INVERSES_PAR_NEGATION:
                positifs += 1
            else:
                negatifs += 1
    total = positifs + negatifs
    return 0.0 if total == 0 else (positifs - negatifs) / total


def detecter_themes(texte):
    t = " " + sans_accents(texte) + " "
    return [theme for theme, racines in THEMES.items() if any(r in t for r in racines)]


def analyser_avis(avis):
    texte = f"{avis.get('titre', '')}. {avis.get('texte', '')}"
    score_note = (avis["note"] - 3) / 2
    score_mots = score_texte(texte)
    score = round(0.6 * score_note + 0.4 * score_mots, 3)
    sentiment = "positif" if score > 0.25 else "negatif" if score < -0.25 else "neutre"
    return {
        **avis,
        "score_note": score_note,
        "score_texte": round(score_mots, 3),
        "score_sentiment": score,
        "sentiment": sentiment,
        "themes": detecter_themes(texte),
        "longueur": len(avis.get("texte", "")),
    }


def resumer(tous):
    n = len(tous)
    notes = Counter(a["note"] for a in tous)
    sentiments = Counter(a["sentiment"] for a in tous)
    themes = Counter(t for a in tous for t in a["themes"])
    themes_neg = Counter(t for a in tous if a["sentiment"] == "negatif" for t in a["themes"])
    par_source = {}
    par_version = {}
    for a in tous:
        s = par_source.setdefault(f"{a.get('app', 'inconnue')}/{a.get('pays', 'inconnu')}",
                                  {"nb": 0, "somme": 0})
        s["nb"] += 1
        s["somme"] += a["note"]
        v = par_version.setdefault(a.get("version") or "inconnue", {"nb": 0, "somme": 0})
        v["nb"] += 1
        v["somme"] += a["note"]
    return {
        "mis_a_jour_le": datetime.now(timezone.utc).isoformat(),
        "nb_avis_uniques": n,
        "note_moyenne": round(sum(a["note"] for a in tous) / n, 2) if n else None,
        "score_sentiment_moyen": round(sum(a["score_sentiment"] for a in tous) / n, 3) if n else None,
        "repartition_notes": {str(k): notes.get(k, 0) for k in range(1, 6)},
        "repartition_sentiments": {k: sentiments.get(k, 0) for k in ("positif", "neutre", "negatif")},
        "themes": dict(themes.most_common()),
        "themes_dans_avis_negatifs": dict(themes_neg.most_common()),
        "par_source": {k: {"nb_avis": d["nb"], "note_moyenne": round(d["somme"] / d["nb"], 2)}
                       for k, d in sorted(par_source.items())},
        "par_version": {k: {"nb_avis": d["nb"], "note_moyenne": round(d["somme"] / d["nb"], 2)}
                        for k, d in sorted(par_version.items())},
        "date_avis_min": min((a["date"] for a in tous if a.get("date")), default=None),
        "date_avis_max": max((a["date"] for a in tous if a.get("date")), default=None),
    }


# --------------------------------------------------------------------------
# S3 et CloudWatch
# --------------------------------------------------------------------------
def lire_json(bucket, cle, defaut=None):
    try:
        corps = s3.get_object(Bucket=bucket, Key=cle)["Body"].read()
    except ClientError as exc:
        if exc.response["Error"]["Code"] in ("NoSuchKey", "404"):
            return defaut
        raise
    return json.loads(corps)


def ecrire_json(bucket, cle, contenu):
    s3.put_object(
        Bucket=bucket,
        Key=cle,
        Body=json.dumps(contenu, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json; charset=utf-8",
    )


def emettre_metriques(fichier, lus, nouveaux, invalides, erreurs, total_uniques):
    """Une ligne JSON au format EMF par fichier : CloudWatch cree les metriques
    AvisPipeline/AvisLus, NouveauxAvis, AvisInvalides et Erreurs. print() ecrit la
    ligne brute, sans prefixe, ce que l'extraction EMF exige."""
    print(json.dumps({
        "_aws": {
            "Timestamp": int(time.time() * 1000),
            "CloudWatchMetrics": [{
                "Namespace": "AvisPipeline",
                "Dimensions": [[]],
                "Metrics": [
                    {"Name": "AvisLus", "Unit": "Count"},
                    {"Name": "NouveauxAvis", "Unit": "Count"},
                    {"Name": "AvisInvalides", "Unit": "Count"},
                    {"Name": "Erreurs", "Unit": "Count"},
                ],
            }],
        },
        "evenement": "fichier_traite",
        "fichier": fichier,
        "AvisLus": lus,
        "NouveauxAvis": nouveaux,
        "AvisInvalides": invalides,
        "Erreurs": erreurs,
        "totalUniques": total_uniques,
    }, ensure_ascii=False))


# --------------------------------------------------------------------------
# Traitement
# --------------------------------------------------------------------------
def traiter_fichier(bucket, cle):
    if not cle.lower().endswith(".json"):
        logger.warning("Fichier ignore (pas un .json) : %s", cle)
        return None

    app, pays, lot = infos_depuis_cle(cle)
    logger.info("Lecture de s3://%s/%s (app=%s, pays=%s)", bucket, cle, app, pays)

    documents = lire_documents(s3.get_object(Bucket=bucket, Key=cle)["Body"].read())
    brut = charger_avis(documents)
    lus = len(brut)

    existants = lire_json(BUCKET_PROCESSED, CLE_INDEX, defaut=[])
    par_id = {a["id"]: a for a in existants}

    nouveaux = []
    invalides = 0
    completes = 0  # avis deja connus dont app/pays etaient inconnus et sont maintenant renseignes
    for a in brut:
        propre = nettoyer(a)
        if propre is None:
            invalides += 1
            continue
        propre["id"] = identifiant(propre)
        app_avis, pays_avis = source_avis(propre, app, pays)
        deja = par_id.get(propre["id"])
        if deja is not None:  # deja vu (autre collecte, autre feed, autre fichier ou doublon interne)
            modifie = False
            if deja.get("app", APP_INCONNUE) == APP_INCONNUE and app_avis != APP_INCONNUE:
                deja["app"] = app_avis
                modifie = True
            if deja.get("pays", PAYS_INCONNU) == PAYS_INCONNU and pays_avis != PAYS_INCONNU:
                deja["pays"] = pays_avis
                modifie = True
            if not deja.get("app_id") and propre.get("app_id"):
                deja["app_id"] = propre["app_id"]
                modifie = True
            completes += modifie
            continue
        enrichi = analyser_avis(propre)
        enrichi.pop("pays_source", None)
        enrichi["app"], enrichi["pays"], enrichi["premier_lot"] = app_avis, pays_avis, lot
        par_id[enrichi["id"]] = enrichi
        nouveaux.append(enrichi)

    if lus == 0 or invalides == lus:
        logger.warning("Aucun avis exploitable dans %s (%d document(s), %d element(s) lus, %d invalides) : "
                       "format inattendu ?", cle, len(documents), lus, invalides)
    sans_app = sum(1 for a in nouveaux if a["app"] == APP_INCONNUE)
    if sans_app:
        logger.warning("%d nouvel(s) avis sans app identifiable dans %s : ni le chemin S3 "
                       "([raw/]<app>/<pays>/<fichier>.json) ni le flux ne la donnent", sans_app, cle)
    if completes:
        logger.info("%d avis deja connus completes (app/pays)", completes)

    total = len(existants) + len(nouveaux)
    if nouveaux or completes:
        tous = existants + nouveaux
        ecrire_json(BUCKET_PROCESSED, CLE_INDEX, tous)
        ecrire_json(BUCKET_PROCESSED, CLE_RESUME, resumer(tous))
    else:
        logger.info("Aucun avis nouveau ni complete : processed/ n'est pas modifie")

    logger.info("Termine : %d document(s), %d lus, %d invalides, %d nouveaux, %d uniques au total",
                len(documents), lus, invalides, len(nouveaux), total)
    emettre_metriques(cle, lus, len(nouveaux), invalides, 0, total)
    return {"fichier": cle, "avis_lus": lus, "avis_invalides": invalides,
            "nouveaux_avis": len(nouveaux), "avis_completes": completes, "total_uniques": total}


def lambda_handler(event, context):
    resultats, erreurs = [], []
    for record in event.get("Records", []):
        bucket = record["s3"]["bucket"]["name"]
        cle = unquote_plus(record["s3"]["object"]["key"])
        try:
            r = traiter_fichier(bucket, cle)
            if r:
                resultats.append(r)
        except Exception as exc:
            logger.exception("Echec du traitement de %s : %s", cle, exc)
            emettre_metriques(cle, 0, 0, 0, 1, 0)
            erreurs.append({"fichier": cle, "erreur": str(exc)})

    if erreurs:
        raise RuntimeError(f"Echec sur {len(erreurs)} fichier(s) : {erreurs}")
    return {"traites": resultats}