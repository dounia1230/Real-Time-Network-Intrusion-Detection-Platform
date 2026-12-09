"""Fonctions "pures" du producteur de rejeu (sans Kafka, sans fichier) : faciles à tester.

- tri des fichiers CSV par la date écrite dans leur nom ;
- lecture du Timestamp (avec correction du format 12 h) ;
- IP source synthétique ;
- horloge de rejeu (combien de temps attendre avant d'envoyer un flux).
"""
import re
import zlib
from datetime import date, datetime, timedelta
from functools import lru_cache

# ---------------------------------------------------------------------------
# 1. Tri des fichiers par date
# ---------------------------------------------------------------------------
# Les noms contiennent la date au format dd-mm-yyyy, ex : Wednesday-14-02-2018_...csv
# On trie sur cette date et PAS sur le jour de la semaine (un nom contient la faute
# "Thuesday", et l'ordre alphabétique mettrait "Friday-02-03" avant "Wednesday-14-02").
_DATE_DANS_LE_NOM = re.compile(r"(\d{2})-(\d{2})-(\d{4})")


def date_from_filename(name):
    """Renvoie la date (datetime.date) écrite dans le nom du fichier."""
    trouve = _DATE_DANS_LE_NOM.search(name)
    if trouve is None:
        raise ValueError(f"Pas de date dd-mm-yyyy dans le nom du fichier : {name}")
    jour, mois, annee = (int(x) for x in trouve.groups())
    return date(annee, mois, jour)


def sort_files_by_date(names):
    """Trie une liste de noms de fichiers du plus ancien au plus récent."""
    return sorted(names, key=date_from_filename)


# ---------------------------------------------------------------------------
# 2. Lecture du Timestamp
# ---------------------------------------------------------------------------
# Format des CSV : "dd/mm/yyyy HH:MM:SS"... mais l'heure est écrite sur 12 h SANS AM/PM :
# les heures vont de 01 à 12. Exemple : l'attaque DoS-Hulk du 16/02 a eu lieu à 13:45
# (documentation officielle du jeu) et apparaît à "01:45" dans le CSV.
# La capture se déroule de 8 h à 18 h environ, donc une heure < 8 est forcément l'après-midi.
PREMIERE_HEURE_DE_CAPTURE = 8


@lru_cache(maxsize=100_000)  # un même Timestamp revient des milliers de fois : on mémorise
def parse_timestamp(text):
    """Convertit "16/02/2018 01:45:00" en datetime(2018, 2, 16, 13, 45, 0)."""
    moment = datetime.strptime(text.strip(), "%d/%m/%Y %H:%M:%S")
    if moment.hour < PREMIERE_HEURE_DE_CAPTURE:
        moment += timedelta(hours=12)  # 01:45 -> 13:45
    return moment


# ---------------------------------------------------------------------------
# 3. Lignes à ignorer et labels
# ---------------------------------------------------------------------------
def is_repeated_header(label):
    """Certains fichiers répètent la ligne d'en-tête au milieu : on la reconnaît à Label == "Label"."""
    return label == "Label"


def is_benign(label):
    return label.strip().lower() == "benign"


# ---------------------------------------------------------------------------
# 4. IP source synthétique (9 fichiers sur 10 n'ont pas d'adresse IP)
# ---------------------------------------------------------------------------
def stable_hash(text):
    """Hachage déterministe : même texte -> même nombre, à chaque exécution.
    (le hash() intégré de Python change d'une exécution à l'autre, on ne peut pas l'utiliser)"""
    return zlib.crc32(text.encode("utf-8"))


def synthetic_src_ip(label, event_time, raw_line):
    """Fabrique une IP source stable pour un flux qui n'en a pas.

    - Trafic bénin : une machine interne 172.31.64.1 à .254, choisie à partir du contenu
      de la ligne (deux lignes identiques ont la même IP, ce qui garde les doublons visibles).
    - Attaque : UNE IP d'attaquant par type d'attaque et par minute, dans 198.18.0.0/15
      (plage réservée aux tests réseau, RFC 2544 : elle n'appartient à personne de réel).
    """
    if is_benign(label):
        n = stable_hash(raw_line)
        return f"172.31.64.{1 + n % 254}"

    minute = event_time.strftime("%Y-%m-%d %H:%M")
    n = stable_hash(f"{label}|{minute}")
    octet2 = 18 + (n >> 24) % 2      # 198.18 ou 198.19
    octet3 = (n >> 16) % 256
    octet4 = 1 + n % 254             # évite .0 et .255
    return f"198.{octet2}.{octet3}.{octet4}"


# ---------------------------------------------------------------------------
# 5. Horloge de rejeu
# ---------------------------------------------------------------------------
class ReplayClock:
    """Décide combien de secondes attendre avant d'envoyer un flux.

    Principe : le flux daté T doit partir à   depart_reel + (T - depart_trafic) / speedup.
    Ainsi l'écart réel entre deux Timestamp est respecté, divisé par speedup, et le temps
    passé à lire / envoyer est déduit de l'attente (le rythme ne dérive pas).
    - en avance -> on attend ; en retard (producteur trop lent) -> on n'attend pas ;
    - grand trou dans le trafic -> on attend au plus max_sleep puis on recale l'horloge ;
    - speedup <= 0 -> jamais d'attente (rejeu le plus vite possible).
    `now` est passé en paramètre (time.monotonic() en vrai) pour pouvoir tester sans attendre.
    """

    def __init__(self, speedup, max_sleep):
        self.speedup = speedup
        self.max_sleep = max_sleep
        self.reset()

    def reset(self):
        """Oublie le point de départ (appelé au début de chaque fichier = nouvelle journée)."""
        self.debut_trafic = None
        self.debut_reel = None

    def delay(self, event_time, now):
        if self.speedup <= 0:
            return 0.0
        if self.debut_trafic is None:          # premier flux : il donne le point de départ
            self.debut_trafic = event_time
            self.debut_reel = now
            return 0.0

        ecart_trafic = (event_time - self.debut_trafic).total_seconds()
        heure_d_envoi = self.debut_reel + ecart_trafic / self.speedup
        attente = heure_d_envoi - now

        if attente > self.max_sleep:
            # Trou dans le trafic (ex : pause de midi) : on n'attend que max_sleep,
            # et on décale le point de départ pour que les flux suivants ne soient pas "en retard".
            self.debut_reel -= attente - self.max_sleep
            attente = self.max_sleep
        return max(attente, 0.0)
