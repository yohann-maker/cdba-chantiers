#!/usr/bin/env python3
"""
CDBA — App Préparation Chantiers
Workflow : Sellsy → William / Didier (prépa = liste matériel) → Slack #commandes-chantier
→ Marina (+ Olivier) commande et met ✅ sur le message → Gina/Marina (planning) → Prêt
(18/11/2026 : Julien part, la commande ne se valide plus dans l'appli mais par ✅ Slack.)
"""

import json
import os
import re
import io
import hashlib
import uuid
import time
import logging
import threading
import urllib.parse
from datetime import datetime, timedelta
from pathlib import Path

from fastapi import FastAPI, Request, Form, HTTPException, Response, UploadFile, File
from fastapi.responses import HTMLResponse, RedirectResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from requests_oauthlib import OAuth1Session
import requests

logger = logging.getLogger("cdba")

# Slack webhook pour notifier les ouvriers (canal #bdc-et-photos-chantiers)
SLACK_WEBHOOK_URL = os.getenv("SLACK_WEBHOOK_CHANTIERS", "")

# URL publique de l'app (pour fabriquer les liens vers les fiches chantier)
APP_BASE_URL = os.getenv("APP_BASE_URL", "https://cdba-chantiers-production.up.railway.app").rstrip("/")

# Alerte Slack "ta partie n'est pas faite" (Option A)
# Préféré : DM via bot token. Repli : @mention dans un canal via webhook.
SLACK_BOT_TOKEN = os.getenv("SLACK_BOT_TOKEN", "")  # xoxb-... → permet d'envoyer des DM
SLACK_WEBHOOK_PROG = os.getenv("SLACK_WEBHOOK_PROG", "") or os.getenv("SLACK_WEBHOOK_CHANTIERS", "")
# IDs Slack des responsables (DM + @mention). Surcouchables par variables d'env.
SLACK_IDS = {
    "William": os.getenv("SLACK_ID_WILLIAM", "U07TJP2G5AT"),
    "Julien": os.getenv("SLACK_ID_JULIEN", "U07TCDNQCH0"),
    "Didier": os.getenv("SLACK_ID_DIDIER", "U08TX0WULTF"),
    "Marina": os.getenv("SLACK_ID_MARINA", "U0B5PH7U8J3"),
    "Olivier": os.getenv("SLACK_ID_OLIVIER", "U07TB3DPA0J"),
}
# Canal où partent les listes « à commander » (Marina met ✅ une fois commandé)
SLACK_CHANNEL_COMMANDES = os.getenv("SLACK_CHANNEL_COMMANDES", "C07TBMWEQF5")  # #commandes-chantier

# ──────────────────────────────────────────────────────
# CONFIG
# ──────────────────────────────────────────────────────

app = FastAPI(title="CDBA Chantiers")

BASE_DIR = Path(__file__).parent
TEMPLATES_DIR = BASE_DIR / "templates"
STATIC_DIR = BASE_DIR / "static"
DATA_DIR = BASE_DIR / "data"
UPLOADS_DIR = DATA_DIR / "uploads"
DATA_DIR.mkdir(exist_ok=True)
UPLOADS_DIR.mkdir(exist_ok=True)

templates = Jinja2Templates(directory=str(TEMPLATES_DIR))
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")
app.mount("/uploads", StaticFiles(directory=str(UPLOADS_DIR)), name="uploads")

# Utilisateurs et mots de passe (via variables d'environnement)
USERS = {
    "william": {"name": "William", "role": "preparateur", "password": os.getenv("PASS_WILLIAM", "cdba2026")},
    "julien": {"name": "Julien", "role": "acheteur", "password": os.getenv("PASS_JULIEN", "cdba2026")},
    "didier": {"name": "Didier", "role": "preparateur", "password": os.getenv("PASS_DIDIER", "cdba2026")},
    "gina": {"name": "Gina", "role": "planificatrice", "password": os.getenv("PASS_GINA", "cdba2026")},
    "marina": {"name": "Marina", "role": "planificatrice", "password": os.getenv("PASS_MARINA", "cdba2026")},
    "yohann": {"name": "Yohann", "role": "admin", "password": os.getenv("PASS_YOHANN", "cdba2026")},
    "olivier": {"name": "Olivier", "role": "admin", "password": os.getenv("PASS_OLIVIER", "cdba2026")},
}

# Sellsy API config (via variables d'environnement)
SELLSY_CONFIG = {
    "api_url": "https://apifeed.sellsy.com/0/",
    "consumer_token": os.getenv("SELLSY_CONSUMER_TOKEN", ""),
    "consumer_secret": os.getenv("SELLSY_CONSUMER_SECRET", ""),
    "user_token": os.getenv("SELLSY_USER_TOKEN", ""),
    "user_secret": os.getenv("SELLSY_USER_SECRET", ""),
}

# Sellsy API v2 (OAuth2 Client Credentials) — pour les fichiers/photos
SELLSY_V2_CONFIG = {
    "client_id": os.getenv("SELLSY_V2_CLIENT_ID", ""),
    "client_secret": os.getenv("SELLSY_V2_CLIENT_SECRET", ""),
}

# Étapes du pipeline Sellsy qu'on veut récupérer
ETAPES_CHANTIER = ["📆 Chantier à programmer", "👷🏼 Chantier à réaliser"]

# Équipe production
EQUIPE_PRODUCTION = ["William", "Geoffrey", "Romain", "Julien", "Didier", "Sous-traitant"]

# Google Calendar OAuth2 (refresh token)
GOOGLE_CAL_CONFIG = {
    "client_id": os.getenv("GOOGLE_CLIENT_ID", ""),
    "client_secret": os.getenv("GOOGLE_CLIENT_SECRET", ""),
    "refresh_token": os.getenv("GOOGLE_REFRESH_TOKEN", ""),
}

# Calendriers des ouvriers
CALENDRIERS_OUVRIERS = {
    "William": "william@groupe-cdba.fr",
    "Geoffrey": "geoffrey@groupe-cdba.fr",
    "Romain": "romain@groupe-cdba.fr",
    "Didier": "didier@groupe-cdba.fr",
    "Julien": "julien@groupe-cdba.fr",
    "Sous-traitant": "c_d274260d63816cecc49f51912e95ee01fc365affee0d574df96612495d178d82@group.calendar.google.com",
}


# ──────────────────────────────────────────────────────
# GOOGLE CALENDAR CLIENT
# ──────────────────────────────────────────────────────

class GoogleCalendarClient:
    TOKEN_URL = "https://oauth2.googleapis.com/token"
    API_BASE = "https://www.googleapis.com/calendar/v3"

    def __init__(self, config):
        self.client_id = config["client_id"]
        self.client_secret = config["client_secret"]
        self.refresh_token = config["refresh_token"]
        self._access_token = None
        self._token_expiry = 0

    def _ensure_token(self):
        if self._access_token and time.time() < (self._token_expiry - 60):
            return
        resp = requests.post(self.TOKEN_URL, data={
            "client_id": self.client_id,
            "client_secret": self.client_secret,
            "refresh_token": self.refresh_token,
            "grant_type": "refresh_token",
        })
        if resp.status_code != 200:
            raise Exception(f"Google OAuth error: {resp.text[:300]}")
        data = resp.json()
        self._access_token = data["access_token"]
        self._token_expiry = time.time() + data.get("expires_in", 3600)

    def _headers(self):
        self._ensure_token()
        return {"Authorization": f"Bearer {self._access_token}"}

    def search_events(self, calendar_id, query, time_min=None, time_max=None):
        """Cherche des events dans un calendrier par mot-clé."""
        if not time_min:
            time_min = datetime.utcnow().strftime("%Y-%m-%dT00:00:00Z")
        if not time_max:
            time_max = (datetime.utcnow() + timedelta(weeks=8)).strftime("%Y-%m-%dT23:59:59Z")
        params = {
            "q": query,
            "timeMin": time_min,
            "timeMax": time_max,
            "singleEvents": "true",
            "maxResults": 50,
        }
        resp = requests.get(
            f"{self.API_BASE}/calendars/{calendar_id}/events",
            headers=self._headers(),
            params=params,
        )
        if resp.status_code != 200:
            logger.warning(f"Google Calendar search error ({calendar_id}): {resp.status_code}")
            return []
        return resp.json().get("items", [])

    def create_event(self, calendar_id, summary, start_date, end_date, description="", location=""):
        """Crée un event journée entière."""
        event = {
            "summary": summary,
            "start": {"date": start_date},
            "end": {"date": end_date},
        }
        if description:
            event["description"] = description
        if location:
            event["location"] = location
        resp = requests.post(
            f"{self.API_BASE}/calendars/{calendar_id}/events",
            headers={**self._headers(), "Content-Type": "application/json"},
            json=event,
        )
        if resp.status_code not in (200, 201):
            raise Exception(f"Google Calendar create error: {resp.status_code} {resp.text[:300]}")
        return resp.json()


def get_gcal_client():
    if not GOOGLE_CAL_CONFIG["refresh_token"]:
        return None
    return GoogleCalendarClient(GOOGLE_CAL_CONFIG)


def _extract_client_nom(client_name):
    """Extrait le nom de famille pour la détection de doublons."""
    if not client_name:
        return ""
    parts = client_name.strip().split()
    # Prend le dernier mot comme nom de famille, ou le premier si c'est en MAJUSCULES
    for part in parts:
        if part == part.upper() and len(part) > 2:
            return part
    return parts[-1] if parts else ""


def _build_event_title(ch):
    """Construit le titre de l'event Calendar : 🤖 NOM Client / Type travaux."""
    client = ch.get("sellsy", {}).get("client", "")
    nom_opp = ch.get("sellsy", {}).get("nom", "")
    return f"🤖 {client} / {nom_opp}"


def create_calendar_events(ch):
    """Crée les events Google Calendar pour un chantier programmé.

    Retourne le nombre d'events créés et les éventuels doublons détectés.
    """
    gcal = get_gcal_client()
    if not gcal:
        return 0, ["Google Calendar non configuré"]

    preparation = ch.get("preparation", {})
    programmation = ch.get("programmation", {})
    sellsy = ch.get("sellsy", {})

    equipe = preparation.get("equipe", [])
    nb_jours = preparation.get("nb_jours", 1)
    date_debut = programmation.get("date_debut", "")

    if not equipe or not date_debut:
        return 0, ["Équipe ou date de début manquante"]

    # Calculer date de fin (all-day events : end = jour APRÈS le dernier jour)
    try:
        start = datetime.strptime(date_debut, "%Y-%m-%d")
        end = start + timedelta(days=nb_jours)
        end_date = end.strftime("%Y-%m-%d")
    except ValueError:
        return 0, [f"Format de date invalide : {date_debut}"]

    # Préparer le contenu
    title = _build_event_title(ch)
    client_name = sellsy.get("client", "")
    montant = sellsy.get("montant", 0)
    contact = sellsy.get("contact", "")
    mobile = sellsy.get("mobile", "")
    adresse = sellsy.get("adresse", "")
    commercial = sellsy.get("commercial", "")

    # Filet anti-event-sans-adresse : si l'adresse stockée est vide (chantier
    # programmé avant qu'une synchro ait enrichi l'adresse, ou adresse ajoutée
    # dans Sellsy après coup), on la re-récupère en direct depuis Sellsy au
    # moment de créer l'event. Sinon le worker reçoit un agenda sans lieu, et
    # l'event n'est jamais corrigé ensuite. On persiste aussi dans le chantier.
    if not adresse.strip():
        client = get_sellsy_client()
        if client:
            try:
                addr, ville, cp_code, prenom, mob = _fetch_opp_details(client, ch["id"])
                if addr:
                    adresse = addr
                    sellsy["adresse"] = addr
                    if ville and not sellsy.get("ville"):
                        sellsy["ville"] = ville
                    if cp_code and not sellsy.get("cp"):
                        sellsy["cp"] = cp_code
                    if mob and not sellsy.get("mobile"):
                        sellsy["mobile"] = mob
                        mobile = mob
            except Exception as e:
                logger.warning(f"Re-fetch adresse opp {ch.get('id')} échoué : {e}")

    # Description complète
    desc_lines = []
    if mobile:
        desc_lines.append(f"Mobile : {mobile}")
    if contact:
        desc_lines.append(f"Contact : {contact}")
    desc_lines.append(f"Montant : {montant:,.0f} € HT".replace(",", " "))
    if commercial:
        desc_lines.append(f"Commercial : {commercial}")
    desc_lines.append(f"Durée : {nb_jours} jour(s)")
    # Lien vers la fiche chantier complète (prestations + photos), sans login
    # &ref=cdba en fin d'URL : caractère sacrifiable si Google Agenda tronque le lien
    fiche_url = f"{APP_BASE_URL}/fiche/{ch['id']}?t={fiche_token(ch['id'])}&ref=cdba"
    desc_lines.append("")
    desc_lines.append("📋 Fiche chantier (détails + photos) :")
    desc_lines.append(fiche_url)
    description = "\n".join(desc_lines)

    # Création (un événement déjà présent ne BLOQUE PAS : un chantier peut être
    # rallongé / re-programmé. On crée quand même, on prévient juste.)
    nom_recherche = _extract_client_nom(client_name)
    created = 0
    messages = []

    for membre in equipe:
        cal_id = CALENDRIERS_OUVRIERS.get(membre)
        if not cal_id:
            messages.append(f"{membre} : pas de calendrier configuré")
            continue

        # On ne saute QUE si un événement strictement identique existe déjà
        # (même titre + même date de début) = re-clic accidentel. Sinon on crée.
        if nom_recherche:
            existing = gcal.search_events(cal_id, nom_recherche)
            if existing:
                exact_dup = any(
                    (e.get("summary") or "").strip() == title.strip()
                    and e.get("start", {}).get("date") == date_debut
                    for e in existing
                )
                if exact_dup:
                    messages.append(f"{membre} : événement identique déjà présent ({title}) — non recréé")
                    continue
                # Événement similaire (autre titre/date) → on PRÉVIENT mais on crée quand même
                messages.append(f"{membre} : ⚠️ un événement existe déjà pour {nom_recherche} ({existing[0].get('summary','')}) — nouvel event créé quand même")

        # Créer l'event
        try:
            gcal.create_event(
                calendar_id=cal_id,
                summary=title,
                start_date=date_debut,
                end_date=end_date,
                description=description,
                location=adresse,
            )
            created += 1
        except Exception as e:
            messages.append(f"{membre} : erreur création → {str(e)[:100]}")

    return created, messages


# ──────────────────────────────────────────────────────
# SELLSY CLIENT
# ──────────────────────────────────────────────────────

class SellsyClient:
    def __init__(self, config):
        self.api_url = config["api_url"]
        self.session = OAuth1Session(
            client_key=config["consumer_token"],
            client_secret=config["consumer_secret"],
            resource_owner_key=config["user_token"],
            resource_owner_secret=config["user_secret"],
        )

    def call(self, method, params=None, retries=3):
        for attempt in range(retries):
            do_in = json.dumps({"method": method, "params": params or {}})
            response = self.session.post(
                self.api_url,
                data={"request": 1, "io_mode": "json", "do_in": do_in},
            )
            if response.status_code == 429 or "LIMIT_REQUEST_REACHED" in response.text:
                time.sleep(2 + attempt * 3)
                continue
            if response.status_code != 200:
                raise Exception(f"HTTP {response.status_code}: {response.text[:300]}")
            data = response.json()
            if data.get("status") == "error":
                err = data.get("error", {})
                if isinstance(err, dict) and "LIMIT" in str(err.get("message", "")):
                    time.sleep(2 + attempt * 3)
                    continue
                raise Exception(f"Sellsy error: {err}")
            # Petit délai entre les appels pour ne pas dépasser la limite
            time.sleep(0.5)
            return data.get("response", data)
        raise Exception(f"Rate limit dépassé après {retries} tentatives pour {method}")

    def call_paginated(self, method, params=None, max_pages=50):
        params = params or {}
        all_results = []
        for page in range(1, max_pages + 1):
            params["pagination"] = {"nbperpage": 100, "pagenum": page}
            resp = self.call(method, params)
            results = resp.get("result", {})
            if isinstance(results, dict):
                all_results.extend(results.values())
            elif isinstance(results, list):
                all_results.extend(results)
            total_pages = int(resp.get("infos", {}).get("nbpages", 1))
            if page >= total_pages:
                break
        return all_results


def get_sellsy_client():
    if not SELLSY_CONFIG["consumer_token"]:
        return None
    return SellsyClient(SELLSY_CONFIG)


class SellsyV2Client:
    """Client pour l'API Sellsy v2 — utilisé pour récupérer les fichiers/photos."""

    BASE_URL = "https://api.sellsy.com/v2"
    TOKEN_URL = "https://login.sellsy.com/oauth2/access-tokens"

    def __init__(self, config):
        self.client_id = config.get("client_id", "")
        self.client_secret = config.get("client_secret", "")
        self._access_token = None
        self._token_expiry = 0

    def _ensure_token(self):
        if self._access_token and time.time() < (self._token_expiry - 60):
            return
        resp = requests.post(self.TOKEN_URL, json={
            "grant_type": "client_credentials",
            "client_id": self.client_id,
            "client_secret": self.client_secret,
        })
        if resp.status_code != 200:
            raise Exception(f"OAuth2 error: {resp.text[:300]}")
        data = resp.json()
        self._access_token = data["access_token"]
        self._token_expiry = time.time() + data.get("expires_in", 3600)

    def get(self, endpoint):
        self._ensure_token()
        resp = requests.get(
            f"{self.BASE_URL}{endpoint}",
            headers={"Authorization": f"Bearer {self._access_token}"},
        )
        if resp.status_code != 200:
            return None
        return resp.json()

    def get_opportunity_files(self, opp_id):
        """Récupère les fichiers (photos, PDF) liés à une opportunité."""
        data = self.get(f"/opportunities/{opp_id}/files")
        if not data:
            return []
        files = []
        for f in data.get("data", []):
            ext = (f.get("extension", "") or "").lower()
            file_id = str(f.get("id", ""))
            files.append({
                "id": file_id,
                "name": f.get("name", ""),
                "extension": ext,
                "size": f.get("size", 0),
                "public_link": f.get("public_link", ""),
                "is_image": ext in ("jpg", "jpeg", "png", "webp", "heic"),
                "created": f.get("created", ""),
            })
        return files

    def get_file_public_link(self, file_id):
        """Récupère le public_link frais d'un fichier Sellsy."""
        data = self.get(f"/files/{file_id}")
        if not data:
            return None
        return data.get("public_link") or None


def get_sellsy_v2_client():
    if not SELLSY_V2_CONFIG["client_id"]:
        return None
    return SellsyV2Client(SELLSY_V2_CONFIG)


# ──────────────────────────────────────────────────────
# PHOTOS EMBALLÉES DANS UN PDF
# ──────────────────────────────────────────────────────
# Les commerciaux envoient parfois leurs photos de visite converties en PDF
# (réflexe iPhone « Scanner un document »). Sellsy les stocke alors avec
# l'extension .pdf : elles n'étaient jamais affichées sur la fiche ouvrier.
# Or ces PDF ne contiennent qu'une page avec la photo JPEG d'origine collée
# dedans → on la ré-extrait telle quelle (sans perte, sans rasterisation).

PDF_PHOTO_CACHE = DATA_DIR / "pdf_photos"
PDF_PHOTO_CACHE.mkdir(exist_ok=True)
PDF_PHOTO_MAX_PX = 1600  # une photo iPhone 24 Mpx pèse 5-12 Mo : illisible en 4G


def is_pdf_file(f):
    return (f.get("extension") or "").lower() == "pdf"


def displayable_files(files):
    """Fichiers montrables dans la galerie : images + PDF (photo extraite)."""
    return [f for f in files if f.get("is_image") or is_pdf_file(f)]


def extract_pdf_photo(file_id, raw):
    """Photo JPEG contenue dans un PDF, ou None si c'est un vrai document.

    Résultat mis en cache sur disque (y compris l'absence de photo) : sans ça
    chaque ouverture de fiche retélécharge des dizaines de Mo depuis Sellsy.
    """
    cache_img = PDF_PHOTO_CACHE / f"{file_id}.jpg"
    cache_none = PDF_PHOTO_CACHE / f"{file_id}.none"
    if cache_img.exists():
        return cache_img.read_bytes()
    if cache_none.exists():
        return None
    try:
        from pypdf import PdfReader
        from PIL import Image

        images = PdfReader(io.BytesIO(raw)).pages[0].images
        if not images:
            cache_none.touch()
            return None
        img = Image.open(io.BytesIO(images[0].data))
        img.thumbnail((PDF_PHOTO_MAX_PX, PDF_PHOTO_MAX_PX))
        buf = io.BytesIO()
        img.convert("RGB").save(buf, "JPEG", quality=82, optimize=True)
        cache_img.write_bytes(buf.getvalue())
        return buf.getvalue()
    except Exception as e:
        logger.warning(f"extract_pdf_photo {file_id}: {e}")
        return None


def document_placeholder(name):
    """Vignette neutre pour un PDF qui n'est pas une photo (devis signé, PV…).

    Évite l'image cassée dans la galerie : l'ouvrier voit une carte cliquable.
    """
    try:
        from PIL import Image, ImageDraw

        img = Image.new("RGB", (800, 600), (233, 237, 242))
        d = ImageDraw.Draw(img)
        d.rectangle([300, 190, 500, 410], outline=(120, 134, 150), width=6)
        d.text((360, 430), "DOCUMENT PDF", fill=(90, 104, 120))
        d.text((360, 450), (name or "")[:40], fill=(120, 134, 150))
        buf = io.BytesIO()
        img.save(buf, "JPEG", quality=80)
        return buf.getvalue()
    except Exception:
        return None


IMG_CACHE = DATA_DIR / "img_small"


def shrink_image(file_id, raw):
    """Photo Sellsy → JPEG ≤ PDF_PHOTO_MAX_PX, en cache disque. None si ce n'est pas une image."""
    try:
        IMG_CACHE.mkdir(exist_ok=True)
        cached = IMG_CACHE / f"{file_id}.jpg" if file_id else None
        if cached and cached.exists():
            return cached.read_bytes()
        from PIL import Image, ImageOps
        im = ImageOps.exif_transpose(Image.open(io.BytesIO(raw)))
        im.thumbnail((PDF_PHOTO_MAX_PX, PDF_PHOTO_MAX_PX))
        buf = io.BytesIO()
        im.convert("RGB").save(buf, "JPEG", quality=82)
        out = buf.getvalue()
        if cached:
            cached.write_bytes(out)
        return out
    except Exception as e:
        logger.warning(f"shrink_image {file_id}: {e}")
        return None


def _post_a_commander(ch, par):
    """Poste la liste matériel dans #commandes-chantier : Marina commande puis met ✅.

    Le message porte le lien de la fiche SANS mot de passe (photos incluses).
    Rien n'est posté si la liste matériel est vide. Retourne une ligne d'historique.
    """
    if not SLACK_BOT_TOKEN:
        return None
    prep = ch.get("preparation", {})
    materiaux = (prep.get("materiaux") or "").strip()
    if not materiaux:
        return "Pas de liste matériel : rien posté dans #commandes-chantier"
    sellsy = ch.get("sellsy", {})
    client = sellsy.get("client", "?")
    ville = sellsy.get("ville", "")
    debut = ch.get("programmation", {}).get("date_debut", "")
    try:
        debut = datetime.strptime(debut, "%Y-%m-%d").strftime("%d/%m") if debut else ""
    except ValueError:
        pass
    maj = " (MISE À JOUR)" if ch.get("commande_slack_ts") else ""
    fiche_url = f"{APP_BASE_URL}/fiche/{ch['id']}?t={fiche_token(ch['id'])}&ref=cdba"
    texte = (f"🛒 *À COMMANDER{maj} : {client}*" + (f" · {ville}" if ville else "")
             + (f" · chantier le {debut}" if debut else " · date pas encore fixée") + "\n"
             + f"Liste préparée par {par}\n\n```{materiaux}```\n"
             + (f"📝 {prep.get('notes')}\n" if prep.get("notes") else "")
             + f"📋 <{fiche_url}|Fiche + photos (sans mot de passe)>\n\n"
             + f"<@{SLACK_IDS['Marina']}> : mets ✅ sur ce message une fois commandé "
             + f"(<@{SLACK_IDS['Olivier']}> en renfort).")
    try:
        r = requests.post("https://slack.com/api/chat.postMessage",
                          headers={"Authorization": f"Bearer {SLACK_BOT_TOKEN}"},
                          json={"channel": SLACK_CHANNEL_COMMANDES, "text": texte,
                                "unfurl_links": False}, timeout=8).json()
        if r.get("ok"):
            ch["commande_slack_ts"] = r.get("ts")
            return "Liste matériel postée dans #commandes-chantier (Marina) ✅"
        logger.warning(f"post à commander KO : {r}")
        return f"Liste matériel NON postée dans Slack ({r.get('error')})"
    except Exception as e:
        logger.warning(f"post à commander : {e}")
        return "Liste matériel NON postée dans Slack (erreur réseau)"


def refresh_sellsy_files(ch):
    """Re-récupère les fichiers Sellsy en direct pour un chantier.

    Le snapshot fait à l'import devient obsolète : si le commercial ajoute des
    photos à l'opportunité APRÈS, ou si les liens publics Sellsy expirent, la
    fiche n'a plus rien à montrer. On rafraîchit donc à la demande.

    Renvoie la liste à jour et met à jour ch['sellsy_files']. En cas de réponse
    vide (Sellsy indisponible OU vraiment aucun fichier), on conserve l'ancien
    snapshot pour ne pas effacer des photos sur une erreur réseau passagère.
    """
    opp_id = ch.get("id")
    v2 = get_sellsy_v2_client()
    if not v2 or not opp_id:
        return ch.get("sellsy_files", [])
    try:
        fresh = v2.get_opportunity_files(opp_id)
    except Exception as e:
        logger.warning(f"refresh_sellsy_files {opp_id}: {e}")
        return ch.get("sellsy_files", [])
    if fresh:
        ch["sellsy_files"] = fresh
        return fresh
    return ch.get("sellsy_files", [])


# ──────────────────────────────────────────────────────
# STOCKAGE LOCAL (JSON)
# ──────────────────────────────────────────────────────

CHANTIERS_FILE = DATA_DIR / "chantiers.json"


def load_chantiers():
    if CHANTIERS_FILE.exists():
        with open(CHANTIERS_FILE) as f:
            return json.load(f)
    return {}


def save_chantiers(chantiers):
    with open(CHANTIERS_FILE, "w") as f:
        json.dump(chantiers, f, indent=2, ensure_ascii=False)


def _strip_html(text):
    """Retire les balises HTML et nettoie le texte."""
    if not text:
        return ""
    text = re.sub(r'<br\s*/?>', '\n', text)
    text = re.sub(r'<[^>]+>', '', text)
    text = text.replace('&amp;', '&').replace('&lt;', '<').replace('&gt;', '>').replace('&nbsp;', ' ')
    return text.strip()


def _fetch_devis_lines(client, doc_id):
    """Récupère les lignes d'un devis Sellsy."""
    try:
        doc = client.call("Document.getOne", {"doctype": "estimate", "docid": doc_id})
        rows = doc.get("map", {}).get("rows", {})
        if isinstance(rows, dict):
            rows = [v for v in rows.values() if isinstance(v, dict)]
        elif not isinstance(rows, list):
            rows = []

        lines = []
        for row in rows:
            name = row.get("name", "")
            if not name:
                continue
            qt_raw = row.get("qt", "0")
            try:
                qt = float(qt_raw)
            except (ValueError, TypeError):
                qt = 0
            unit = row.get("unit", "")
            notes = _strip_html(row.get("notes", ""))
            unit_amount = row.get("unitAmount", "0")
            try:
                unit_amount = float(unit_amount)
            except (ValueError, TypeError):
                unit_amount = 0

            lines.append({
                "reference": name,
                "description": notes,
                "quantite": qt,
                "unite": unit,
                "prix_unitaire": unit_amount,
            })
        return lines
    except Exception as e:
        return [{"reference": "Erreur", "description": str(e), "quantite": 0, "unite": "", "prix_unitaire": 0}]


def _extract_address_from_dict(data):
    """Extrait adresse, ville, CP depuis un dict Sellsy (client/prospect).
    Cherche dans les structures imbriquées (address, thirdAddress, etc.)
    et les champs plats (addr_part1, addr_zip, etc.).
    Retourne (adresse_complete, ville, cp).
    """
    if not isinstance(data, dict):
        return "", "", ""

    # 1) Structure imbriquée (Client.getOne → address: list ou dict)
    for addr_key in ("thirdAddress", "address", "shipAddress", "corpAddress"):
        addr_block = data.get(addr_key)
        if not addr_block:
            continue
        # Sellsy peut renvoyer une liste d'adresses — prendre la principale ou la première
        if isinstance(addr_block, list):
            main = next((a for a in addr_block if a.get("isMain") == "Y"), None)
            addr_block = main or (addr_block[0] if addr_block else None)
        if not isinstance(addr_block, dict):
            continue
        zip_code = str(addr_block.get("zip", "") or "").strip()
        town = str(addr_block.get("town", "") or "").strip()
        part1 = str(addr_block.get("part1", "") or "").strip()
        part2 = str(addr_block.get("part2", "") or "").strip()
        parts = [p for p in [part1, part2, f"{zip_code} {town}".strip()] if p]
        address = ", ".join(parts)
        if address:
            return address, town, zip_code

    # 2) Champs plats (addr_part1, addr_zip, addr_town)
    zip_code = str(data.get("addr_zip", data.get("addressZip", "")) or "").strip()
    town = str(data.get("addr_town", data.get("addressTown", "")) or "").strip()
    part1 = str(data.get("addr_part1", data.get("addressPart1", "")) or "").strip()
    if part1 or zip_code or town:
        parts = [p for p in [part1, f"{zip_code} {town}".strip()] if p]
        return ", ".join(parts), town, zip_code

    return "", "", ""


def _fetch_opp_details(client, opp_id):
    """Récupère adresse, prénom et mobile depuis l'opportunité Sellsy.
    Cascade : contacts de l'opp → fiche client (Client.getOne).
    Retourne (adresse, ville, cp, prenom, mobile).
    """
    prenom = ""
    mobile = ""
    address = ""
    ville = ""
    cp = ""

    try:
        resp = client.call("Opportunities.getOne", {"id": opp_id})

        # Prénom + mobile depuis contacts de l'opp
        contacts = resp.get("contacts", [])
        if isinstance(contacts, list) and contacts:
            c = contacts[0]
            prenom = c.get("forename", "") or ""
            mobile = c.get("mobile", "") or c.get("tel", "") or ""

        # Mobile fallback depuis thirdDetails
        if not mobile:
            third = resp.get("thirdDetails", {})
            if isinstance(third, dict):
                mobile = third.get("mobile", "") or third.get("tel", "") or ""

        # Adresse depuis la fiche client (Client.getOne)
        third_id = resp.get("linkedid", "")
        if third_id and str(third_id) != "0":
            for method, param in [("Client.getOne", "clientid"), ("Prospects.getOne", "id")]:
                try:
                    tiers = client.call(method, {param: third_id})
                    address, ville, cp = _extract_address_from_dict(tiers)
                    if address:
                        break
                except Exception:
                    continue

    except Exception:
        pass

    return address, ville, cp, prenom, mobile


def sync_from_sellsy(force_ids=None):
    """Synchronise les opportunités chantier depuis Sellsy avec lignes de devis et fichiers.

    force_ids : opps à importer même si leur étape Sellsy n'est pas encore
    « chantier » (fiche manuelle urgente, sans toucher à l'étape : c'est Gina qui la passe)."""
    force_ids = {str(i) for i in (force_ids or [])}
    client = get_sellsy_client()
    if not client:
        return {"error": "Sellsy non configuré"}

    v2_client = get_sellsy_v2_client()

    chantiers = load_chantiers()
    nouvelles = 0

    try:
        opps = client.call_paginated("Opportunities.getList")
    except Exception as e:
        return {"error": str(e)}

    for opp in opps:
        step_label = opp.get("stepLabel", opp.get("step_label", ""))
        opp_id = str(opp.get("id", opp.get("ident", "")))
        if not opp_id:
            continue
        if step_label not in ETAPES_CHANTIER and opp_id not in force_ids:
            continue

        # Si déjà dans notre base, on met à jour les infos Sellsy mais on garde les données saisies
        if opp_id in chantiers:
            chantiers[opp_id]["sellsy"] = _extract_opp_data(opp)
            s = chantiers[opp_id]["sellsy"]

            # Enrichir adresse/ville/CP, prénom et mobile si manquants
            if not s.get("ville") or not s.get("contact_prenom"):
                try:
                    addr, ville, cp_code, prenom, mob = _fetch_opp_details(client, opp_id)
                    if not s.get("ville") and addr:
                        s["adresse"] = addr
                        s["ville"] = ville
                        s["cp"] = cp_code
                    if not s.get("contact_prenom") and prenom:
                        s["contact_prenom"] = prenom
                    if not s.get("mobile") and mob:
                        s["mobile"] = mob
                except Exception:
                    pass

            # Re-fetch devis si manquant ou en erreur
            existing_lines = s.get("devis_lines", [])
            has_error = any(l.get("reference") == "Erreur" for l in existing_lines)
            if not existing_lines or has_error:
                try:
                    detail = client.call("Opportunities.getOne", {"id": opp_id})
                    main_doc_id = detail.get("mainDocId")
                    if main_doc_id and str(main_doc_id) != "0":
                        s["devis_lines"] = _fetch_devis_lines(client, main_doc_id)
                        doc_info = client.call("Document.getOne", {"doctype": "estimate", "docid": main_doc_id})
                        s["devis_ref"] = doc_info.get("ident", "")
                except Exception:
                    pass

            # Mettre à jour les fichiers Sellsy (re-fetch si pas d'id stocké)
            existing_files = chantiers[opp_id].get("sellsy_files", [])
            needs_refresh = not existing_files or (existing_files and not existing_files[0].get("id"))
            if v2_client and needs_refresh:
                try:
                    chantiers[opp_id]["sellsy_files"] = v2_client.get_opportunity_files(opp_id)
                except Exception:
                    pass
            continue

        # Récupérer les détails enrichis
        opp_data = _extract_opp_data(opp)

        # Récupérer les lignes du devis principal
        detail = None
        try:
            detail = client.call("Opportunities.getOne", {"id": opp_id})
        except Exception:
            pass

        devis_lines = []
        devis_ref = ""
        if detail:
            main_doc_id = detail.get("mainDocId")
            if main_doc_id and str(main_doc_id) != "0":
                devis_lines = _fetch_devis_lines(client, main_doc_id)
                try:
                    doc_info = client.call("Document.getOne", {"doctype": "estimate", "docid": main_doc_id})
                    devis_ref = doc_info.get("ident", "")
                except Exception:
                    pass

        # Récupérer adresse, prénom et mobile depuis l'opp + fiche client
        address, ville, cp_code, prenom, mob = _fetch_opp_details(client, opp_id)
        opp_data["adresse"] = address
        opp_data["ville"] = ville
        opp_data["cp"] = cp_code
        if prenom and not opp_data.get("contact_prenom"):
            opp_data["contact_prenom"] = prenom
        if mob and not opp_data.get("mobile"):
            opp_data["mobile"] = mob
        opp_data["devis_ref"] = devis_ref
        opp_data["devis_lines"] = devis_lines

        # Récupérer les fichiers/photos via API v2
        sellsy_files = []
        if v2_client:
            try:
                sellsy_files = v2_client.get_opportunity_files(opp_id)
            except Exception as e:
                logger.warning(f"Erreur fichiers opp {opp_id}: {e}")

        # Nouveau chantier
        chantiers[opp_id] = {
            "id": opp_id,
            "sellsy": opp_data,
            "sellsy_files": sellsy_files,
            "etape": "a_preparer",
            "preparation": {},
            "commande": {},
            "programmation": {},
            "photos": [],
            "historique": [{
                "action": "Importé depuis Sellsy",
                "par": "système",
                "date": datetime.now().isoformat(),
            }],
            "created_at": datetime.now().isoformat(),
        }
        nouvelles += 1

    save_chantiers(chantiers)
    return {"nouvelles": nouvelles, "total": len(chantiers)}


def _extract_opp_data(opp):
    """Extrait les données utiles d'une opportunité Sellsy."""
    amount = opp.get("potential", opp.get("amount", opp.get("estimateAmount", 0)))
    try:
        amount = float(amount)
    except (ValueError, TypeError):
        amount = 0

    client_name = opp.get("thirdName", opp.get("linkedName", ""))
    contact_name = opp.get("contactName", opp.get("contactFullName", ""))
    contact_prenom = opp.get("contactForename", opp.get("contactFirstName", ""))

    # Téléphone mobile — on cherche dans plusieurs champs
    mobile = (
        opp.get("contactMobile", "")
        or opp.get("contactPhone", "")
        or opp.get("thirdMobile", "")
        or opp.get("thirdPhone", "")
        or opp.get("phoneMobile", "")
        or opp.get("mobile", "")
        or ""
    )

    return {
        "nom": opp.get("name", opp.get("ident", "")),
        "client": client_name,
        "contact": contact_name,
        "contact_prenom": contact_prenom,
        "mobile": mobile,
        "montant": amount,
        "step": opp.get("stepLabel", opp.get("step_label", "")),
        # Sellsy v1 renvoie "ownerFullname" (n minuscule) — on essaie les variantes par sécurité
        "commercial": (opp.get("ownerFullname") or opp.get("ownerFullName")
                       or opp.get("owner_fullname") or ""),
        "created": opp.get("created", ""),
        "description": opp.get("description", ""),
    }


# ──────────────────────────────────────────────────────
# CALCUL ÉTAPE (non séquentiel)
# ──────────────────────────────────────────────────────

def _compute_etape(ch):
    """Calcule l'étape du chantier selon les validations faites (ordre libre)."""
    has_prepa = bool(ch.get("preparation", {}).get("valide_par"))
    has_commande = bool(ch.get("commande", {}).get("valide_par"))
    has_prog = bool(ch.get("programmation", {}).get("valide_par"))

    if has_prepa and has_commande and has_prog:
        return "pret"

    # Compter combien d'étapes sont validées
    done = sum([has_prepa, has_commande, has_prog])
    if done == 0:
        return "en_cours"  # rien validé encore
    if done >= 1 and not (has_prepa and has_commande and has_prog):
        return "en_cours"  # partiellement validé

    return "pret"


# ──────────────────────────────────────────────────────
# AUTH (cookies simples)
# ──────────────────────────────────────────────────────

def make_token(username):
    secret = os.getenv("SESSION_SECRET", "cdba-chantiers-2026")
    return hashlib.sha256(f"{username}:{secret}".encode()).hexdigest()[:32]


def fiche_token(chantier_id):
    """Token non devinable pour accéder à la fiche chantier publique (sans login).

    Stable par chantier (pas de stockage) : permet de partager le lien dans
    l'agenda Google et que les ouvriers l'ouvrent sans mot de passe.
    """
    secret = os.getenv("SESSION_SECRET", "cdba-chantiers-2026")
    return hashlib.sha256(f"fiche:{chantier_id}:{secret}".encode()).hexdigest()[:16]


def valid_fiche_token(chantier_id, t):
    """Valide le token de fiche, en tolérant une troncature de fin.

    Google Agenda (mobile) coupe parfois le ou les derniers caractères d'une URL
    auto-détectée en fin de description. On accepte donc un préfixe du vrai token
    (≥ 12 caractères hex = ~48 bits, reste non devinable).
    """
    full = fiche_token(chantier_id)
    return bool(t) and len(t) >= 12 and full.startswith(t)


def get_current_user(request: Request):
    token = request.cookies.get("session")
    if not token:
        return None
    for username, info in USERS.items():
        if make_token(username) == token:
            return {"username": username, **info}
    return None


# ──────────────────────────────────────────────────────
# ROUTES
# ──────────────────────────────────────────────────────

@app.get("/sectorisation", response_class=HTMLResponse)
async def sectorisation():
    html_path = STATIC_DIR / "sectorisation.html"
    return HTMLResponse(content=html_path.read_text(encoding="utf-8"))


@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    user = get_current_user(request)
    if not user:
        return RedirectResponse("/login", status_code=302)
    return RedirectResponse("/board", status_code=302)


@app.get("/login", response_class=HTMLResponse)
async def login_page(request: Request):
    return templates.TemplateResponse("login.html", {"request": request, "error": None})


@app.post("/login")
async def login(request: Request, username: str = Form(...), password: str = Form(...)):
    username = username.lower().strip()
    user = USERS.get(username)
    # Tolérant aux claviers de téléphone : majuscule auto et espace ajouté ignorés
    if not user or user["password"].strip().lower() != password.strip().lower():
        return templates.TemplateResponse("login.html", {
            "request": request,
            "error": "Identifiant ou mot de passe incorrect"
        })
    response = RedirectResponse("/board", status_code=302)
    response.set_cookie("session", make_token(username), max_age=86400 * 30, httponly=True)
    return response


@app.get("/logout")
async def logout():
    response = RedirectResponse("/login", status_code=302)
    response.delete_cookie("session")
    return response


LAST_SYNC_FILE = DATA_DIR / "last_sync.txt"
SYNC_INTERVAL = 900  # 15 minutes
_sync_lock = threading.Lock()
_sync_running = False


def _should_auto_sync():
    """Vérifie si le dernier sync date de plus de 15 minutes."""
    if not LAST_SYNC_FILE.exists():
        return True
    try:
        ts = float(LAST_SYNC_FILE.read_text().strip())
        return (time.time() - ts) > SYNC_INTERVAL
    except (ValueError, OSError):
        return True


def _record_sync():
    LAST_SYNC_FILE.write_text(str(time.time()))


def _background_sync():
    """Lance le sync Sellsy en arrière-plan."""
    global _sync_running
    try:
        _sync_running = True
        sync_from_sellsy()
        _record_sync()
    except Exception as e:
        logger.warning(f"Erreur sync arrière-plan : {e}")
    finally:
        _sync_running = False


@app.get("/board", response_class=HTMLResponse)
async def board(request: Request):
    user = get_current_user(request)
    if not user:
        return RedirectResponse("/login", status_code=302)

    # Auto-sync en arrière-plan (ne bloque PAS la page)
    if _should_auto_sync() and not _sync_running:
        with _sync_lock:
            if not _sync_running:
                thread = threading.Thread(target=_background_sync, daemon=True)
                thread.start()

    chantiers = load_chantiers()
    syncing = _sync_running

    show_old = request.query_params.get("show_old") == "1"
    cutoff = datetime.now() - timedelta(days=30)
    masques_count = 0

    colonnes = {
        "en_cours": {"label": "En cours", "color": "#f97316", "icon": "🟠", "chantiers": []},
        "pret": {"label": "Prêt", "color": "#22c55e", "icon": "🟢", "chantiers": []},
        "termine": {"label": "Terminé", "color": "#64748b", "icon": "✅", "chantiers": []},
    }

    for ch in sorted(chantiers.values(), key=lambda x: x.get("created_at", "")):
        # Enrichir ville/CP depuis l'adresse si pas encore présent
        sellsy = ch.get("sellsy", {})
        if not sellsy.get("ville") and sellsy.get("adresse"):
            m = re.search(r"(\d{5})\s+(.+?)(?:,|$)", sellsy["adresse"])
            if m:
                sellsy["cp"] = m.group(1)
                sellsy["ville"] = m.group(2).strip()
        # Chantier marqué terminé = colonne terminé
        if ch.get("termine", {}).get("valide_par"):
            ch["etape"] = "termine"
            # Masquage des terminés > 30j (sauf si show_old=1)
            valide_le = ch.get("termine", {}).get("valide_le", "")
            if not show_old and valide_le:
                try:
                    if datetime.fromisoformat(valide_le) < cutoff:
                        masques_count += 1
                        continue
                except ValueError:
                    pass
            colonnes["termine"]["chantiers"].append(ch)
            continue
        # Étape manuelle forcée via drag&drop (prévaut sur le recalcul auto)
        if ch.get("etape_manuelle") in ("en_cours", "pret"):
            ch["etape"] = ch["etape_manuelle"]
            colonnes[ch["etape_manuelle"]]["chantiers"].append(ch)
            continue
        # Recalculer l'étape
        etape = _compute_etape(ch)
        ch["etape"] = etape
        if etape in colonnes:
            colonnes[etape]["chantiers"].append(ch)

    return templates.TemplateResponse("board.html", {
        "request": request,
        "user": user,
        "colonnes": colonnes,
        "equipe": EQUIPE_PRODUCTION,
        "syncing": syncing,
        "show_old": show_old,
        "masques_count": masques_count,
    })


@app.get("/chantier/{chantier_id}", response_class=HTMLResponse)
async def chantier_detail(request: Request, chantier_id: str):
    user = get_current_user(request)
    if not user:
        return RedirectResponse("/login", status_code=302)

    chantiers = load_chantiers()
    ch = chantiers.get(chantier_id)
    if not ch:
        raise HTTPException(404, "Chantier non trouvé")

    return templates.TemplateResponse("chantier.html", {
        "request": request,
        "user": user,
        "ch": ch,
        "equipe": EQUIPE_PRODUCTION,
        "fiche_url": f"/fiche/{chantier_id}?t={fiche_token(chantier_id)}",
    })


@app.get("/sellsy-file/{chantier_id}/{file_index}")
async def sellsy_file_proxy(request: Request, chantier_id: str, file_index: int, t: str = ""):
    """Proxy les images Sellsy pour éviter le blocage par les ad blockers.

    Accès : utilisateur connecté OU token de fiche valide (lien agenda ouvrier).
    """
    if not valid_fiche_token(chantier_id, t):
        user = get_current_user(request)
        if not user:
            raise HTTPException(401, "Non autorisé")
    chantiers = load_chantiers()
    ch = chantiers.get(chantier_id)
    if not ch:
        raise HTTPException(404, "Chantier non trouvé")
    # Images + PDF (même logique que le template)
    images = displayable_files(ch.get("sellsy_files", []))
    if file_index < 0 or file_index >= len(images):
        raise HTTPException(404, "Image non trouvée")
    img = images[file_index]

    # PDF déjà converti : on sert le cache sans rien retélécharger
    if is_pdf_file(img) and img.get("id"):
        cached = PDF_PHOTO_CACHE / f"{img['id']}.jpg"
        if cached.exists():
            return Response(content=cached.read_bytes(), media_type="image/jpeg",
                            headers={"Cache-Control": "public, max-age=86400"})

    public_link = img.get("public_link")
    # Télécharger et servir l'image directement
    resp = requests.get(public_link, timeout=15) if public_link else None
    # Lien Sellsy expiré/absent → on en redemande un frais via l'API et on réessaie
    if resp is None or resp.status_code != 200:
        v2 = get_sellsy_v2_client()
        fresh_link = v2.get_file_public_link(img.get("id")) if (v2 and img.get("id")) else None
        if fresh_link:
            resp = requests.get(fresh_link, timeout=30)
        if resp is None or resp.status_code != 200:
            raise HTTPException(502, "Impossible de récupérer le fichier")

    # PDF : en sortir la photo, sinon vignette « document »
    if is_pdf_file(img):
        photo = extract_pdf_photo(img.get("id") or "x", resp.content)
        if photo:
            return Response(content=photo, media_type="image/jpeg", headers={
                "Cache-Control": "public, max-age=86400",
            })
        placeholder = document_placeholder(img.get("name"))
        if placeholder:
            return Response(content=placeholder, media_type="image/jpeg", headers={
                "Cache-Control": "public, max-age=86400",
            })

    small = shrink_image(img.get("id") or "", resp.content)
    if small:
        return Response(content=small, media_type="image/jpeg",
                        headers={"Cache-Control": "public, max-age=86400"})
    content_type = resp.headers.get("Content-Type", "image/jpeg")
    return Response(content=resp.content, media_type=content_type, headers={
        "Cache-Control": "public, max-age=86400",
    })


@app.get("/fiche/{chantier_id}", response_class=HTMLResponse)
async def fiche_publique(request: Request, chantier_id: str, t: str = ""):
    """Fiche chantier publique pour les ouvriers (accès par token, sans login).

    Ouvre directement une page propre (imprimable en PDF) avec tous les détails
    de l'intervention + les photos. Lien inséré dans l'event Google Agenda.
    """
    if not valid_fiche_token(chantier_id, t):
        raise HTTPException(403, "Lien invalide ou expiré")
    chantiers = load_chantiers()
    ch = chantiers.get(chantier_id)
    if not ch:
        raise HTTPException(404, "Chantier non trouvé")

    sellsy = ch.get("sellsy", {})
    # Adresse pour lien itinéraire Google Maps
    adresse = sellsy.get("adresse", "")
    ville = sellsy.get("ville", "")
    cp = sellsy.get("cp", "")
    adresse_maps = adresse or f"{cp} {ville}".strip()

    # Date de début formatée FR
    date_fr = ""
    date_debut = ch.get("programmation", {}).get("date_debut", "")
    if date_debut:
        try:
            date_fr = datetime.strptime(date_debut, "%Y-%m-%d").strftime("%d/%m/%Y")
        except ValueError:
            date_fr = date_debut

    # Photos : images Sellsy (rafraîchies en direct) + photos uploadées
    sellsy_files = refresh_sellsy_files(ch)
    save_chantiers(chantiers)
    sellsy_images = displayable_files(sellsy_files)

    return templates.TemplateResponse("fiche.html", {
        "request": request,
        "ch": ch,
        "token": t,
        "sellsy_images": sellsy_images,
        "adresse_maps": adresse_maps,
        "date_fr": date_fr,
    })


@app.post("/chantier/{chantier_id}/preparation")
async def save_preparation(
    request: Request,
    chantier_id: str,
    nb_personnes: int = Form(...),
    nb_jours: int = Form(...),
    equipe: list = Form(default=[]),
    materiaux: str = Form(""),
    notes: str = Form(""),
):
    user = get_current_user(request)
    if not user:
        raise HTTPException(401)

    chantiers = load_chantiers()
    ch = chantiers.get(chantier_id)
    if not ch:
        raise HTTPException(404)

    # Sans équipe, la programmation automatique est impossible et le chantier
    # se retrouve bloqué (préparation "validée" mais rien à programmer).
    equipe = [m for m in equipe if m]
    if not equipe:
        qs = urllib.parse.urlencode({
            "msg": "Préparation NON validée : il faut cocher au moins une personne dans l'équipe, "
                   "sinon l'agenda ne peut pas être rempli.",
            "lvl": "err",
        })
        return RedirectResponse(f"/chantier/{chantier_id}?{qs}", status_code=302)

    ch.pop("preparation_draft", None)
    ch["preparation"] = {
        "nb_personnes": nb_personnes,
        "nb_jours": nb_jours,
        "equipe": equipe,
        "materiaux": materiaux,
        "notes": notes,
        "valide_par": user["name"],
        "valide_le": datetime.now().isoformat(),
    }
    ch["etape"] = _compute_etape(ch)
    ch["historique"].append({
        "action": f"Préparation validée ({nb_jours}j, {nb_personnes} pers.)",
        "par": user["name"],
        "date": datetime.now().isoformat(),
    })

    res = _post_a_commander(ch, user["name"])
    if res:
        ch["historique"].append({"action": res, "par": "Automatisation", "date": datetime.now().isoformat()})
    _check_and_send_slack_recap(ch)
    save_chantiers(chantiers)
    return RedirectResponse(f"/chantier/{chantier_id}", status_code=302)


@app.post("/chantier/{chantier_id}/commande")
async def save_commande(request: Request, chantier_id: str):
    user = get_current_user(request)
    if not user:
        raise HTTPException(401)

    form = await request.form()
    fournisseur = form.get("fournisseur", "")
    reference_commande = form.get("reference_commande", "")
    notes = form.get("notes", "")

    chantiers = load_chantiers()
    ch = chantiers.get(chantier_id)
    if not ch:
        raise HTTPException(404)

    ch["commande"] = {
        "fournisseur": fournisseur,
        "reference_commande": reference_commande,
        "notes": notes,
        "valide_par": user["name"],
        "valide_le": datetime.now().isoformat(),
        "factures": ch.get("commande", {}).get("factures", []),
    }
    ch["etape"] = _compute_etape(ch)
    ch["historique"].append({
        "action": "Commande matériaux validée",
        "par": user["name"],
        "date": datetime.now().isoformat(),
    })

    _check_and_send_slack_recap(ch)
    save_chantiers(chantiers)
    return RedirectResponse(f"/chantier/{chantier_id}", status_code=302)


@app.post("/chantier/{chantier_id}/facture")
async def upload_facture(request: Request, chantier_id: str):
    """Upload une facture matériaux (photo ou PDF)."""
    user = get_current_user(request)
    if not user:
        raise HTTPException(401)

    form = await request.form()
    fichier = form.get("facture")
    if not fichier or not fichier.filename:
        return RedirectResponse(f"/chantier/{chantier_id}", status_code=302)

    chantiers = load_chantiers()
    ch = chantiers.get(chantier_id)
    if not ch:
        raise HTTPException(404)

    ext = Path(fichier.filename).suffix.lower()
    if ext not in ('.jpg', '.jpeg', '.png', '.webp', '.heic', '.pdf'):
        raise HTTPException(400, "Format non supporté (JPG, PNG, PDF)")

    chantier_uploads = UPLOADS_DIR / chantier_id
    chantier_uploads.mkdir(exist_ok=True)

    file_id = uuid.uuid4().hex[:8]
    filename = f"facture_{file_id}{ext}"
    filepath = chantier_uploads / filename
    content = await fichier.read()
    with open(filepath, "wb") as f:
        f.write(content)

    if "commande" not in ch:
        ch["commande"] = {}
    if "factures" not in ch["commande"]:
        ch["commande"]["factures"] = []

    ch["commande"]["factures"].append({
        "filename": filename,
        "original_name": fichier.filename,
        "uploaded_by": user["name"],
        "uploaded_at": datetime.now().isoformat(),
    })

    ch["historique"].append({
        "action": f"Facture ajoutée : {fichier.filename}",
        "par": user["name"],
        "date": datetime.now().isoformat(),
    })

    save_chantiers(chantiers)
    return RedirectResponse(f"/chantier/{chantier_id}", status_code=302)


def _get_busy_dates(gcal, calendar_id, weeks=8):
    """Récupère les dates occupées d'un calendrier sur les N prochaines semaines."""
    now = datetime.utcnow()
    time_min = now.strftime("%Y-%m-%dT00:00:00Z")
    time_max = (now + timedelta(weeks=weeks)).strftime("%Y-%m-%dT23:59:59Z")

    busy = set()
    try:
        params = {
            "timeMin": time_min,
            "timeMax": time_max,
            "singleEvents": "true",
            "maxResults": 250,
        }
        resp = requests.get(
            f"{gcal.API_BASE}/calendars/{calendar_id}/events",
            headers=gcal._headers(),
            params=params,
        )
        if resp.status_code != 200:
            return busy
        for ev in resp.json().get("items", []):
            start = ev.get("start", {})
            end = ev.get("end", {})
            # Event journée entière
            if "date" in start:
                s = datetime.strptime(start["date"], "%Y-%m-%d")
                e = datetime.strptime(end["date"], "%Y-%m-%d")
                d = s
                while d < e:
                    busy.add(d.strftime("%Y-%m-%d"))
                    d += timedelta(days=1)
            # Event avec horaire (on bloque la journée)
            elif "dateTime" in start:
                dt = start["dateTime"][:10]
                busy.add(dt)
    except Exception:
        pass
    return busy


# Jours fériés France 2026
JOURS_FERIES_2026 = {
    "2026-01-01", "2026-04-06", "2026-04-07", "2026-05-01", "2026-05-08",
    "2026-05-14", "2026-05-25", "2026-07-14", "2026-08-15", "2026-11-01",
    "2026-11-11", "2026-12-25",
}


def _find_earliest_slot(equipe, nb_jours):
    """Trouve le premier créneau de nb_jours consécutifs (lun-ven) où toute l'équipe est libre.

    Commence à chercher à partir de demain, sur 8 semaines.
    Retourne la date de début (str YYYY-MM-DD) ou None.
    """
    gcal = get_gcal_client()
    if not gcal:
        return None

    # Collecter les dates occupées pour chaque membre de l'équipe
    all_busy = set()
    for membre in equipe:
        cal_id = CALENDRIERS_OUVRIERS.get(membre)
        if not cal_id:
            continue
        busy = _get_busy_dates(gcal, cal_id)
        all_busy |= busy  # Union : une date est bloquée si UN SEUL membre est occupé

    # Chercher le premier créneau libre
    today = datetime.now()
    # Commencer au prochain jour ouvré (min demain)
    candidate = today + timedelta(days=1)

    for _ in range(56):  # 8 semaines max
        # Vérifier que nb_jours consécutifs sont libres
        slot_ok = True
        check_date = candidate
        days_found = 0

        while days_found < nb_jours:
            date_str = check_date.strftime("%Y-%m-%d")

            # Sauter week-end et fériés
            if check_date.weekday() >= 5 or date_str in JOURS_FERIES_2026:
                check_date += timedelta(days=1)
                continue

            if date_str in all_busy:
                slot_ok = False
                break

            days_found += 1
            if days_found < nb_jours:
                check_date += timedelta(days=1)

        if slot_ok:
            return candidate.strftime("%Y-%m-%d")

        # Passer au jour ouvré suivant
        candidate += timedelta(days=1)
        while candidate.weekday() >= 5 or candidate.strftime("%Y-%m-%d") in JOURS_FERIES_2026:
            candidate += timedelta(days=1)

    return None


@app.post("/chantier/{chantier_id}/programmation")
async def save_programmation(
    request: Request,
    chantier_id: str,
    mode: str = Form("auto"),
    date_debut: str = Form(""),
    notes: str = Form(""),
):
    user = get_current_user(request)
    if not user:
        raise HTTPException(401)

    chantiers = load_chantiers()
    ch = chantiers.get(chantier_id)
    if not ch:
        raise HTTPException(404)

    equipe = ch.get("preparation", {}).get("equipe", [])
    nb_jours = ch.get("preparation", {}).get("nb_jours", 1)

    def _redir(msg, lvl="ok"):
        """Redirige vers la fiche chantier avec un message visible (banner)."""
        qs = urllib.parse.urlencode({"msg": msg, "lvl": lvl})
        return RedirectResponse(f"/chantier/{chantier_id}?{qs}", status_code=302)

    # Mode auto : trouver le premier créneau libre
    if mode == "auto":
        if not equipe:
            if ch.get("preparation", {}).get("valide_par"):
                detail = ("la préparation est validée mais AUCUNE personne n'a été cochée dans l'équipe. "
                          "Clique sur « Modifier » dans Préparation et coche les ouvriers.")
            else:
                detail = "la préparation (William) n'est pas encore faite."
            return _redir(
                f"Impossible de programmer en automatique : {detail} "
                "Tu peux aussi forcer une date manuellement (mais sans équipe, aucun événement agenda ne sera créé).",
                "err")
        found_date = _find_earliest_slot(equipe, nb_jours)
        if found_date:
            date_debut = found_date
        else:
            ch["historique"].append({
                "action": "Programmation auto : aucun créneau trouvé sur 8 semaines",
                "par": "système",
                "date": datetime.now().isoformat(),
            })
            save_chantiers(chantiers)
            return _redir(
                "Aucun créneau libre trouvé sur 8 semaines pour l'équipe. Choisis une date manuellement.",
                "err")

    if not date_debut:
        # Manuel sans date saisie : on ne valide rien, mais on le DIT (plus d'échec silencieux)
        return _redir("Aucune date saisie. Choisis une date, ou utilise le mode automatique.", "err")

    try:
        start_dt = datetime.strptime(date_debut, "%Y-%m-%d")
        semaine = str(start_dt.isocalendar()[1])
    except ValueError:
        semaine = ""

    ch["programmation"] = {
        "semaine": semaine,
        "date_debut": date_debut,
        "mode": mode,
        "notes": notes,
        "valide_par": user["name"],
        "valide_le": datetime.now().isoformat(),
    }
    ch["etape"] = _compute_etape(ch)

    action_label = f"Programmé auto S{semaine} ({date_debut})" if mode == "auto" else f"Programmé manuellement S{semaine}"
    ch["historique"].append({
        "action": action_label,
        "par": user["name"],
        "date": datetime.now().isoformat(),
    })

    # Création Google Calendar + récap (tous les utilisateurs autorisés, pas que Gina)
    created = 0
    cal_error = None
    cal_messages = []
    if equipe and date_debut:
        try:
            created, cal_messages = create_calendar_events(ch)
            cal_action = f"Agenda : {created} event(s) créé(s)"
            if cal_messages:
                cal_action += f" — {'; '.join(cal_messages)}"
            ch["historique"].append({
                "action": cal_action,
                "par": "système",
                "date": datetime.now().isoformat(),
            })
            try:
                _update_weekly_recap(ch)
            except Exception as e:
                logger.warning(f"Erreur MAJ récap hebdo : {e}")
        except Exception as e:
            cal_error = str(e)[:120]
            ch["historique"].append({
                "action": f"Erreur création agenda : {cal_error}",
                "par": "système",
                "date": datetime.now().isoformat(),
            })

    save_chantiers(chantiers)

    # Étapes encore à faire (pour prévenir William / Julien)
    manque = []
    if not ch.get("preparation", {}).get("valide_par"):
        manque.append("Préparation (William)")

    # Message clair selon le résultat de la création d'agenda
    if not equipe:
        msg = (f"Programmé le {date_debut}, mais AUCUN événement agenda créé : pas d'équipe "
               f"(la préparation de William n'est pas faite).")
        lvl = "warn"
    elif cal_error:
        msg = f"Programmé le {date_debut}, mais ERREUR à la création de l'agenda : {cal_error}"
        lvl = "err"
    elif created == 0:
        detail = "; ".join(cal_messages) if cal_messages else "raison inconnue"
        msg = f"Programmé le {date_debut}, mais AUCUN événement agenda créé ({detail})."
        lvl = "warn"
    else:
        msg = f"Programmé le {date_debut} — {created} événement(s) créé(s) dans l'agenda."
        lvl = "ok"
        # Prévenir si un événement existait déjà (créé quand même)
        warns = [m for m in cal_messages if "⚠️" in m or "déjà présent" in m]
        if warns:
            msg += " Note : " + " ; ".join(warns)
            lvl = "warn"

    if manque:
        msg += " ⚠️ Reste à faire avant que le chantier soit prêt : " + ", ".join(manque) + "."
        if lvl == "ok":
            lvl = "warn"
        # Option A : prévenir activement William / Julien sur Slack
        if SLACK_BOT_TOKEN or SLACK_WEBHOOK_PROG:
            notif_results = _notify_prog_pending(ch, manque, date_debut, user["name"])
            for line in notif_results:
                ch["historique"].append({
                    "action": line,
                    "par": "système",
                    "date": datetime.now().isoformat(),
                })
            save_chantiers(chantiers)  # re-sauver l'historique avec le résultat des notifs
            if any("✅" in l for l in notif_results):
                msg += " Ils ont été prévenus sur Slack (visible dans l'Historique)."

    return _redir(msg, lvl)


def _update_weekly_recap(ch):
    """Met à jour l'event récap 📊 du samedi de la semaine de FIN du chantier.

    Règle : chantiers multi-semaines comptés dans la semaine de FIN.
    Format titre : 📊 Récap S{num} — {total} € HT
    Format description : une ligne par chantier (CLIENT : montant € HT)
    """
    gcal = get_gcal_client()
    if not gcal:
        return

    programmation = ch.get("programmation", {})
    preparation = ch.get("preparation", {})
    date_debut = programmation.get("date_debut", "")
    montant = ch.get("sellsy", {}).get("montant", 0)
    nb_jours = preparation.get("nb_jours", 1)
    if not date_debut or not montant:
        return

    try:
        start = datetime.strptime(date_debut, "%Y-%m-%d")
    except ValueError:
        return

    # Date de fin du chantier (dernier jour ouvré)
    end = start + timedelta(days=max(nb_jours - 1, 0))

    # Trouver le samedi de la semaine de FIN
    days_to_saturday = (5 - end.weekday()) % 7
    if days_to_saturday == 0 and end.weekday() != 5:
        days_to_saturday = 7  # si dimanche, samedi suivant
    saturday = end + timedelta(days=days_to_saturday)
    sat_str = saturday.strftime("%Y-%m-%d")
    sun_str = (saturday + timedelta(days=1)).strftime("%Y-%m-%d")
    week_num = saturday.isocalendar()[1]

    yohann_cal = "yohann@groupe-cdba.fr"
    client_name = ch.get("sellsy", {}).get("client", "")

    # Chercher un event 📊 existant ce samedi
    existing = gcal.search_events(
        yohann_cal, "📊",
        time_min=f"{sat_str}T00:00:00Z",
        time_max=f"{sun_str}T00:00:00Z",
    )

    recap_event = None
    for ev in existing:
        if "📊" in ev.get("summary", ""):
            recap_event = ev
            break

    new_line = f"{client_name} : {montant:.0f} € HT"

    if recap_event:
        # Mettre à jour l'event existant
        desc = recap_event.get("description", "")

        # Éviter les doublons (si même client déjà listé)
        if client_name and client_name in desc:
            return

        # Ajouter la nouvelle ligne
        lines = [l.strip() for l in desc.strip().split("\n") if l.strip()]
        lines.append(new_line)

        # Recalculer le total depuis toutes les lignes
        total = 0
        for line in lines:
            match = re.search(r"([\d\s]+)\s*€", line.replace("\u202f", "").replace(" ", ""))
            if match:
                try:
                    total += int(match.group(1).replace(" ", ""))
                except ValueError:
                    pass

        updated_title = f"📊 Récap S{week_num} — {total:,.0f} € HT".replace(",", " ")
        updated_desc = "\n".join(lines)

        event_id = recap_event["id"]
        try:
            requests.patch(
                f"{gcal.API_BASE}/calendars/{yohann_cal}/events/{event_id}",
                headers={**gcal._headers(), "Content-Type": "application/json"},
                json={"summary": updated_title, "description": updated_desc},
            )
        except Exception:
            pass

    else:
        # Créer un nouvel event récap 📊
        title = f"📊 Récap S{week_num} — {montant:,.0f} € HT".replace(",", " ")
        try:
            gcal.create_event(
                calendar_id=yohann_cal,
                summary=title,
                start_date=sat_str,
                end_date=sun_str,
                description=new_line,
            )
        except Exception:
            pass


@app.post("/chantier/{chantier_id}/photos")
async def upload_photos(
    request: Request,
    chantier_id: str,
    photos: list[UploadFile] = File(...),
):
    user = get_current_user(request)
    if not user:
        raise HTTPException(401)

    chantiers = load_chantiers()
    ch = chantiers.get(chantier_id)
    if not ch:
        raise HTTPException(404)

    if "photos" not in ch:
        ch["photos"] = []

    chantier_uploads = UPLOADS_DIR / chantier_id
    chantier_uploads.mkdir(exist_ok=True)

    for photo in photos:
        if not photo.filename:
            continue
        ext = Path(photo.filename).suffix.lower()
        if ext not in ('.jpg', '.jpeg', '.png', '.webp', '.heic'):
            continue
        file_id = uuid.uuid4().hex[:8]
        filename = f"{file_id}{ext}"
        filepath = chantier_uploads / filename
        content = await photo.read()
        with open(filepath, "wb") as f:
            f.write(content)

        ch["photos"].append({
            "filename": filename,
            "original_name": photo.filename,
            "uploaded_by": user["name"],
            "uploaded_at": datetime.now().isoformat(),
        })

    ch["historique"].append({
        "action": f"{len(photos)} photo(s) ajoutée(s)",
        "par": user["name"],
        "date": datetime.now().isoformat(),
    })

    save_chantiers(chantiers)
    return RedirectResponse(f"/chantier/{chantier_id}", status_code=302)


@app.post("/chantier/{chantier_id}/termine")
async def save_termine(
    request: Request,
    chantier_id: str,
    jours_reels: float = Form(...),
    notes: str = Form(""),
):
    user = get_current_user(request)
    if not user:
        raise HTTPException(401)

    chantiers = load_chantiers()
    ch = chantiers.get(chantier_id)
    if not ch:
        raise HTTPException(404)

    nb_jours_prevu = ch.get("preparation", {}).get("nb_jours", 0)

    ch["termine"] = {
        "jours_reels": jours_reels,
        "jours_prevus": nb_jours_prevu,
        "notes": notes,
        "valide_par": user["name"],
        "valide_le": datetime.now().isoformat(),
    }
    ch["etape"] = "termine"
    ch["historique"].append({
        "action": f"Chantier terminé — {jours_reels}j réels (prévu {nb_jours_prevu}j)",
        "par": user["name"],
        "date": datetime.now().isoformat(),
    })

    save_chantiers(chantiers)
    return RedirectResponse(f"/chantier/{chantier_id}", status_code=302)


@app.post("/chantier/{chantier_id}/move")
async def move_chantier(request: Request, chantier_id: str, etape: str = Form(...)):
    """Déplacement manuel d'un chantier (drag&drop kanban) — sans Calendar ni récap.
    Trace dans l'historique qui a fait le déplacement."""
    user = get_current_user(request)
    if not user:
        raise HTTPException(401)

    if etape not in ("en_cours", "pret", "termine"):
        raise HTTPException(400, "Étape invalide")

    chantiers = load_chantiers()
    ch = chantiers.get(chantier_id)
    if not ch:
        raise HTTPException(404)

    ancienne = ch.get("etape", "en_cours")
    now_iso = datetime.now().isoformat()

    if etape == "termine":
        ch["termine"] = {
            "jours_reels": ch.get("preparation", {}).get("nb_jours", 0),
            "jours_prevus": ch.get("preparation", {}).get("nb_jours", 0),
            "notes": "Déplacé manuellement (sans Calendar)",
            "valide_par": user["name"],
            "valide_le": now_iso,
            "mode": "manuel",
        }
        action = f"Déplacé manuellement vers Terminé (sans Calendar)"

    elif etape == "en_cours":
        if ch.get("termine", {}).get("valide_par"):
            ch["termine"] = {}
            action = "Remis en cours depuis Terminé"
        else:
            action = "Déplacé vers En cours"

    elif etape == "pret":
        if ch.get("termine", {}).get("valide_par"):
            ch["termine"] = {}
        action = "Déplacé manuellement vers Prêt"

    ch["etape"] = etape
    ch["etape_manuelle"] = etape  # force l'étape dans le kanban (prévaut sur _compute_etape)
    ch.setdefault("historique", []).append({
        "action": action,
        "par": user["name"],
        "date": now_iso,
    })
    save_chantiers(chantiers)
    return JSONResponse({"ok": True, "ancienne_etape": ancienne, "nouvelle_etape": etape})


@app.post("/chantier/{chantier_id}/reset/{step}")
async def reset_step(request: Request, chantier_id: str, step: str):
    user = get_current_user(request)
    if not user:
        raise HTTPException(401)

    if step not in ("preparation", "commande", "programmation", "termine"):
        raise HTTPException(400, "Étape invalide")

    chantiers = load_chantiers()
    ch = chantiers.get(chantier_id)
    if not ch:
        raise HTTPException(404)

    old_data = ch.get(step, {})
    old_by = old_data.get("valide_par", "?")

    ch[step] = {}
    if step == "preparation" and old_data:
        # On garde les valeurs pour préremplir le formulaire (sinon tout est à ressaisir).
        ch["preparation_draft"] = old_data
    if step in ("preparation", "commande"):
        ch.pop("slack_recap_sent", None)
    ch["etape"] = _compute_etape(ch)
    ch["historique"].append({
        "action": f"{step.capitalize()} réinitialisée (était validée par {old_by})",
        "par": user["name"],
        "date": datetime.now().isoformat(),
    })

    save_chantiers(chantiers)
    return RedirectResponse(f"/chantier/{chantier_id}", status_code=302)


def _send_slack_recap_chantier(ch):
    """Envoie un récap Slack quand préparation ET commande sont validées.
    Contient : infos chantier, matériaux, fournisseur, notes William + Julien.
    """
    if not SLACK_WEBHOOK_URL:
        return
    try:
        sellsy = ch.get("sellsy", {})
        prep = ch.get("preparation", {})
        cmd = ch.get("commande", {})

        client = sellsy.get("client", "?")
        prenom = sellsy.get("contact_prenom", "")
        nom_opp = sellsy.get("nom", "")
        adresse = sellsy.get("adresse", "")
        mobile = sellsy.get("mobile", "")
        montant = sellsy.get("montant", 0)
        ville = sellsy.get("ville", "")
        cp = sellsy.get("cp", "")
        lieu = f"{cp} {ville}".strip() if ville or cp else ""

        nom_client = f"{prenom} {client}".strip() if prenom else client

        # Infos préparation
        nb_jours = prep.get("nb_jours", "?")
        nb_pers = prep.get("nb_personnes", "?")
        equipe = ", ".join(prep.get("equipe", []))
        materiaux = prep.get("materiaux", "")
        notes_prep = prep.get("notes", "")

        # Infos commande
        fournisseur = cmd.get("fournisseur", "")
        ref_cmd = cmd.get("reference_commande", "")
        notes_cmd = cmd.get("notes", "")

        blocks = [
            {
                "type": "header",
                "text": {"type": "plain_text", "text": f"🔧 Chantier prêt — {nom_client}"}
            },
            {
                "type": "section",
                "text": {"type": "mrkdwn", "text": (
                    f"*{nom_client}*" + (f" — {lieu}" if lieu else "") + "\n"
                    f"📋 {nom_opp}\n"
                    f"📍 {adresse}\n"
                    + (f"📱 {mobile}\n" if mobile else "")
                    + f"💰 {montant:.0f} € HT\n"
                    f"👷 {nb_pers} pers. × {nb_jours} jour(s) — {equipe}"
                )}
            },
        ]

        # Matériaux
        if materiaux:
            blocks.append({
                "type": "section",
                "text": {"type": "mrkdwn", "text": f"*🧱 Matériaux :*\n```{materiaux}```"}
            })

        # Commande / fournisseur
        cmd_lines = []
        if fournisseur:
            cmd_lines.append(f"🏪 Fournisseur : *{fournisseur}*")
        if ref_cmd:
            cmd_lines.append(f"📦 Réf. commande : {ref_cmd}")
        if cmd_lines:
            blocks.append({
                "type": "section",
                "text": {"type": "mrkdwn", "text": "\n".join(cmd_lines)}
            })

        # Notes William + Julien
        notes_lines = []
        if notes_prep:
            blocks.append({
                "type": "section",
                "text": {"type": "mrkdwn", "text": f"*📝 Note de {prep.get('valide_par', 'William')} (prépa) :*\n>{notes_prep}"}
            })
        if notes_cmd:
            blocks.append({
                "type": "section",
                "text": {"type": "mrkdwn", "text": f"*📝 Note de {cmd.get('valide_par', 'Julien')} (commande) :*\n>{notes_cmd}"}
            })

        # Lien vers la fiche chantier complète (détails + photos), ouvrable sans login
        fiche_url = f"{APP_BASE_URL}/fiche/{ch['id']}?t={fiche_token(ch['id'])}&ref=cdba"
        blocks.append({
            "type": "section",
            "text": {"type": "mrkdwn", "text": f"📋 <{fiche_url}|Ouvrir la fiche chantier complète (détails + photos)>"}
        })

        # Photos Sellsy (rafraîchies en direct) + photos uploadées manuellement
        photos_urls = []
        tok = fiche_token(ch["id"])
        for idx, f in enumerate(displayable_files(refresh_sellsy_files(ch))):
            # 18/11/2026 : TOUJOURS via le proxy de l'appli (photo allégée < 1 Mo, lien
            # sans mot de passe qui redemande un lien Sellsy frais si besoin). William ne
            # pouvait pas rouvrir les photos envoyées en direct (photos iPhone 2-12 Mo).
            photos_urls.append((f"{APP_BASE_URL}/sellsy-file/{ch['id']}/{idx}?t={tok}",
                                f.get("name", "Photo Sellsy")))
        for p in ch.get("photos", []):
            if p.get("url"):
                photos_urls.append((p["url"], p.get("name", "Photo chantier")))

        if photos_urls:
            blocks.append({
                "type": "section",
                "text": {"type": "mrkdwn", "text": f"*📸 Photos ({len(photos_urls)}) :*"}
            })
            for url, alt in photos_urls[:10]:  # Slack limite ~50 blocks, on cap à 10 photos
                blocks.append({
                    "type": "image",
                    "image_url": url,
                    "alt_text": alt,
                })

        requests.post(SLACK_WEBHOOK_URL, json={"blocks": blocks}, timeout=5)
    except Exception as e:
        logger.warning(f"Erreur envoi Slack récap chantier : {e}")


def _notify_prog_pending(ch, manque_labels, date_debut, par):
    """Option A : prévient William/Julien qu'un chantier vient d'être programmé
    alors que LEUR partie n'est pas encore faite.

    Préféré : DM personnel (bot token). Repli : @mention dans un canal (webhook).


    Retourne une liste de chaînes décrivant ce qui a été envoyé (pour l'historique).
    """
    if not manque_labels:
        return []
    results = []
    sellsy = ch.get("sellsy", {})
    client = sellsy.get("client", "?")
    ville = sellsy.get("ville", "")
    url = f"{APP_BASE_URL}/chantier/{ch['id']}"
    entete = f"🔔 Chantier *{client}*" + (f" — {ville}" if ville else "") + f" programmé le {date_debut} (par {par})."

    # Qui est responsable de chaque partie manquante (label -> prénom)
    responsables = {}
    for label in manque_labels:
        name = "William" if "William" in label else ("Julien" if "Julien" in label else "")
        if name:
            responsables.setdefault(name, []).append(label)

    # 1) DM personnel si bot token dispo
    if SLACK_BOT_TOKEN:
        sent_any = False
        for name, labels in responsables.items():
            sid = SLACK_IDS.get(name)
            if not sid:
                results.append(f"DM {name} : pas d'ID Slack configuré")
                continue
            taches = ", ".join(labels)
            text = (f"{entete}\n⚠️ Ta partie n'est pas encore faite : *{taches}*.\n"
                    f"👉 Complète-la dans l'app : {url}")
            try:
                r = requests.post(
                    "https://slack.com/api/chat.postMessage",
                    headers={"Authorization": f"Bearer {SLACK_BOT_TOKEN}"},
                    json={"channel": sid, "text": text},
                    timeout=5,
                )
                if r.json().get("ok"):
                    sent_any = True
                    results.append(f"DM Slack envoyé à {name} ({taches}) ✅")
                else:
                    err = r.json().get("error", "?")
                    results.append(f"DM Slack {name} ÉCHEC ({err})")
                    logger.warning(f"DM Slack KO ({name}): {r.text[:150]}")
            except Exception as e:
                results.append(f"DM Slack {name} ÉCHEC ({str(e)[:60]})")
                logger.warning(f"Erreur DM Slack {name} : {e}")
        if sent_any:
            return results  # DM envoyé, pas besoin du repli canal

    # 2) Repli : @mention dans le canal (webhook)
    if SLACK_WEBHOOK_PROG:
        mentions = " ".join(f"<@{SLACK_IDS[n]}>" if SLACK_IDS.get(n) else f"*{n}*" for n in responsables)
        lignes = "\n".join(f"• {m}" for m in manque_labels)
        text = f"{entete}\n⚠️ Parties pas encore faites :\n{lignes}\n{mentions} → à compléter : {url}"
        try:
            requests.post(SLACK_WEBHOOK_PROG, json={"text": text}, timeout=5)
            results.append(f"Alerte Slack postée dans le canal (mentions {', '.join(responsables)}) ✅")
        except Exception as e:
            results.append(f"Alerte Slack canal ÉCHEC ({str(e)[:60]})")
            logger.warning(f"Erreur notif Slack programmation : {e}")

    return results


def _check_and_send_slack_recap(ch):
    """Vérifie si prépa + commande sont validées → envoie le récap Slack (une seule fois)."""
    prep = ch.get("preparation", {})
    cmd = ch.get("commande", {})
    prog = ch.get("programmation", {})
    if prep.get("valide_par") and (cmd.get("valide_par") or prog.get("date_debut")) and not ch.get("slack_recap_sent"):
        ch["slack_recap_sent"] = True
        threading.Thread(target=_send_slack_recap_chantier, args=(ch,), daemon=True).start()


@app.post("/chantier/{chantier_id}/note")
async def add_note(request: Request, chantier_id: str):
    user = get_current_user(request)
    if not user:
        raise HTTPException(401)

    form = await request.form()
    texte = form.get("texte", "").strip()
    if not texte:
        return RedirectResponse(f"/chantier/{chantier_id}", status_code=302)

    chantiers = load_chantiers()
    ch = chantiers.get(chantier_id)
    if not ch:
        raise HTTPException(404)

    if "notes_suivi" not in ch:
        ch["notes_suivi"] = []

    ch["notes_suivi"].append({
        "texte": texte,
        "par": user["name"],
        "date": datetime.now().isoformat(),
    })

    ch["historique"].append({
        "action": f"Note ajoutée : {texte[:50]}{'...' if len(texte) > 50 else ''}",
        "par": user["name"],
        "date": datetime.now().isoformat(),
    })

    save_chantiers(chantiers)
    return RedirectResponse(f"/chantier/{chantier_id}", status_code=302)


@app.post("/sync")
async def sync(request: Request):
    user = get_current_user(request)
    if not user:
        raise HTTPException(401)
    # Sync en arrière-plan
    if not _sync_running:
        with _sync_lock:
            if not _sync_running:
                thread = threading.Thread(target=_background_sync, daemon=True)
                thread.start()
    return RedirectResponse("/board", status_code=302)


@app.get("/api/sync")
async def api_sync(request: Request):
    user = get_current_user(request)
    if not user:
        raise HTTPException(401)
    result = sync_from_sellsy()
    return JSONResponse(result)


@app.get("/api/debug/{chantier_id}")
async def debug_chantier(request: Request, chantier_id: str):
    user = get_current_user(request)
    if not user:
        raise HTTPException(401)
    chantiers = load_chantiers()
    ch = chantiers.get(chantier_id)
    if not ch:
        raise HTTPException(404)
    sellsy = ch.get("sellsy", {})
    return JSONResponse({
        "client": sellsy.get("client"),
        "contact": sellsy.get("contact"),
        "contact_prenom": sellsy.get("contact_prenom"),
        "ville": sellsy.get("ville"),
        "cp": sellsy.get("cp"),
        "adresse": sellsy.get("adresse"),
        "slack_recap_sent": ch.get("slack_recap_sent"),
        "preparation_validee": bool(ch.get("preparation", {}).get("valide_par")),
        "commande_validee": bool(ch.get("commande", {}).get("valide_par")),
        "env_slack": bool(SLACK_WEBHOOK_URL),
        "sellsy_files": ch.get("sellsy_files", []),
    })


# ──────────────────────────────────────────────────────
# API EXTERNE (clé API pour scripts / dashboard)
# ──────────────────────────────────────────────────────

API_KEY = os.getenv("API_KEY", "")


def _check_api_key(request: Request):
    """Vérifie la clé API (header ou query param)."""
    if not API_KEY:
        raise HTTPException(503, "API_KEY non configurée sur le serveur")
    key = request.headers.get("X-API-Key") or request.query_params.get("key")
    if key != API_KEY:
        raise HTTPException(401, "Clé API invalide")


@app.get("/api/test-dm")
async def api_test_dm(request: Request, user: str = "U07SVVBTWMV"):
    """Test : demande au bot d'envoyer un DM (vérifie token + scope). Protégé par clé API."""
    _check_api_key(request)
    if not SLACK_BOT_TOKEN:
        return JSONResponse({"ok": False, "error": "SLACK_BOT_TOKEN absent dans Railway"})
    try:
        r = requests.post(
            "https://slack.com/api/chat.postMessage",
            headers={"Authorization": f"Bearer {SLACK_BOT_TOKEN}"},
            json={"channel": user, "text": "✅ Test CDBA Chantiers — le bot peut bien t'envoyer un DM. (message de test, tu peux l'ignorer)"},
            timeout=8,
        )
        data = r.json()
        # On ne renvoie que le statut, jamais le token
        return JSONResponse({"ok": data.get("ok"), "error": data.get("error"), "channel": data.get("channel")})
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)[:150]})


@app.get("/api/chantiers")
async def api_list_chantiers(request: Request):
    """Liste tous les chantiers avec leur état (pour scripts externes)."""
    _check_api_key(request)
    chantiers = load_chantiers()
    result = []
    for cid, ch in chantiers.items():
        s = ch.get("sellsy", {})
        prog = ch.get("programmation", {})
        cmd = ch.get("commande", {})
        prep = ch.get("preparation", {})
        result.append({
            "id": cid,
            "etape": ch.get("etape", "?"),
            "client": s.get("client", ""),
            "contact": s.get("contact", ""),
            "ville": s.get("ville", ""),
            "montant": s.get("montant", 0),
            "sellsy_step": s.get("stepLabel", s.get("step_label", "")),
            "preparation_validee": bool(prep.get("valide_par")),
            "commande_validee": bool(cmd.get("valide_par")),
            "programmation_validee": bool(prog.get("date_debut")),
            "date_debut": prog.get("date_debut", ""),
            "date_fin": prog.get("date_fin", ""),
            "equipe": prep.get("equipe", []),
            "nb_jours": prep.get("nb_jours", 0),
            "created_at": ch.get("created_at", ""),
            # Lien public de la fiche (même format que l'event agenda auto) :
            # permet à un script / Claude de l'ajouter dans un event créé à la main
            "fiche_url": f"{APP_BASE_URL}/fiche/{cid}?t={fiche_token(cid)}&ref=cdba",
        })
    return JSONResponse(result)


ETAPES_ORDRE = ["a_preparer", "a_commander", "a_programmer", "termine"]
ETAPES_LABELS = {
    "a_preparer": "À préparer",
    "a_commander": "À commander",
    "a_programmer": "À programmer",
    "termine": "Terminé",
}


@app.post("/api/chantiers/{chantier_id}/import")
async def api_import_chantier(request: Request, chantier_id: str):
    """Crée la fiche d'une opp Sellsy tout de suite, sans attendre son passage en étape chantier."""
    _check_api_key(request)
    result = sync_from_sellsy(force_ids=[chantier_id])
    ch = load_chantiers().get(chantier_id)
    if not ch:
        raise HTTPException(404, f"Opp {chantier_id} introuvable dans Sellsy ({result})")
    return JSONResponse({**result, "id": chantier_id,
                         "fiche_url": f"{APP_BASE_URL}/fiche/{chantier_id}?t={fiche_token(chantier_id)}&ref=cdba",
                         "nb_fichiers": len(ch.get("sellsy_files", []))})


@app.post("/api/chantiers/{chantier_id}/etape")
async def api_set_etape(request: Request, chantier_id: str):
    """Change l'étape d'un chantier (pour mise à jour en masse)."""
    _check_api_key(request)
    body = await request.json()
    nouvelle_etape = body.get("etape")
    if nouvelle_etape not in ETAPES_ORDRE:
        raise HTTPException(400, f"Étape invalide. Valeurs possibles : {ETAPES_ORDRE}")

    chantiers = load_chantiers()
    ch = chantiers.get(chantier_id)
    if not ch:
        raise HTTPException(404, "Chantier non trouvé")

    ancienne = ch.get("etape")
    ch["etape"] = nouvelle_etape
    ch.setdefault("historique", []).append({
        "action": f"Étape changée : {ETAPES_LABELS.get(ancienne, ancienne)} → {ETAPES_LABELS.get(nouvelle_etape, nouvelle_etape)}",
        "par": "api",
        "date": datetime.now().isoformat(),
    })
    save_chantiers(chantiers)
    return JSONResponse({"ok": True, "id": chantier_id, "ancienne_etape": ancienne, "nouvelle_etape": nouvelle_etape})
