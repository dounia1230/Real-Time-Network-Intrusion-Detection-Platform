"""Producteur de rejeu : CSV CSE-CIC-IDS2018 -> topic Kafka "flows.raw".

Simule une sonde réseau : les flux sont envoyés un par un, en JSON, dans l'ordre
chronologique, en respectant les écarts de temps réels divisés par SPEEDUP.

Lancement (dans Docker) :
    docker compose --profile replay run --rm -e LIMIT=10000 replay-producer
Lancement (depuis Windows, Kafka exposé sur localhost:29092) :
    $env:DATA_DIR="data"; $env:LIMIT="10000"; python ingestion/replay_producer.py

Étapes pour chaque fichier (un fichier = une journée) :
  1. tri externe du fichier par date (les lignes ne sont pas dans l'ordre dans les CSV) ;
  2. pour chaque ligne triée : construction du message JSON, attente éventuelle
     (horloge de rejeu), envoi dans Kafka avec l'IP source comme clé.
"""
import heapq
import json
import os
import signal
import sys
import tempfile
import time
from datetime import datetime, timezone

from confluent_kafka import KafkaException, Producer

from replay_utils import (
    ReplayClock,
    date_from_filename,
    is_repeated_header,
    parse_timestamp,
    sort_files_by_date,
    synthetic_src_ip,
)

# ---------------------------------------------------------------------------
# Configuration par variables d'environnement
# ---------------------------------------------------------------------------
BOOTSTRAP_SERVERS = os.getenv("BOOTSTRAP_SERVERS", "localhost:29092")
TOPIC = os.getenv("TOPIC", "flows.raw")
DATA_DIR = os.getenv("DATA_DIR", "data")
SPEEDUP = float(os.getenv("SPEEDUP", "60"))     # x60 : 1 min de trafic = 1 s de rejeu ; 0 = sans attente
LIMIT = int(os.getenv("LIMIT", "0"))            # nombre max de messages (0 = tout)
MAX_SLEEP = float(os.getenv("MAX_SLEEP", "5"))  # pause max en secondes

PROGRESSION_TOUTES_LES = 10_000   # affiche la progression toutes les 10 000 lignes
TAILLE_MORCEAU = 250_000          # lignes par morceau du tri externe (pic mesuré : 222 Mo de RAM)
TAMPON_LECTURE = 1 << 20          # lecture des CSV par blocs de 1 Mo (voir lire_lignes)

# Compteurs globaux (mis à jour aussi par le callback de Kafka)
compteurs = {"envoyes": 0, "confirmes": 0, "erreurs": 0, "entetes": 0, "invalides": 0,
             "hors_journee": 0}


# ---------------------------------------------------------------------------
# Lecture et tri externe d'un fichier CSV
# ---------------------------------------------------------------------------
def lire_entete(chemin):
    with open(chemin, encoding="utf-8", errors="replace") as f:
        return f.readline().rstrip("\r\n").split(",")


def lire_lignes(chemin, entete):
    """Lit le CSV LIGNE PAR LIGNE (jamais en entier) et renvoie (clé de tri, ligne brute).
    Les en-têtes répétés et les lignes invalides sont ignorés et comptés.
    Les CSV ne contiennent aucun guillemet : on peut découper sur les virgules.
    Pour aller vite, on ne découpe pas les 80 colonnes : seulement le Timestamp et le Label."""
    if entete[-1] != "Label":
        raise ValueError(f"La dernière colonne devrait être Label : {chemin}")
    nb_virgules = len(entete) - 1
    i_timestamp = entete.index("Timestamp")
    cles = {}  # cache "Timestamp brut" -> clé de tri (un même Timestamp revient très souvent)
    # Lecture en BINAIRE avec un tampon de 1 Mo : sous Docker Desktop, chaque lecture traverse
    # le partage de fichiers Windows -> Linux (~0,5 ms par appel). En mode texte, Python lit
    # par blocs de 8 Ko : 24 s pour 358 Mo. En binaire avec un tampon de 1 Mo : 5 s (mesuré).
    with open(chemin, "rb", buffering=TAMPON_LECTURE) as f:
        f.readline()  # saute la ligne d'en-tête
        for brut in f:
            ligne = brut.decode("utf-8", errors="replace").rstrip("\r\n")
            if ligne.count(",") != nb_virgules:           # mauvais nombre de colonnes
                compteurs["invalides"] += 1
                continue
            label = ligne[ligne.rfind(",") + 1:]           # dernière colonne
            if is_repeated_header(label):
                compteurs["entetes"] += 1
                continue
            texte = ligne.split(",", i_timestamp + 1)[i_timestamp]
            cle = cles.get(texte)
            if cle is None:
                try:
                    # Clé de tri = date ISO "2018-02-14T08:31:01" (ordre alphabétique = ordre chronologique)
                    cle = parse_timestamp(texte).isoformat()
                except ValueError:
                    compteurs["invalides"] += 1
                    continue
                cles[texte] = cle
            yield cle, ligne


def ecrire_morceau_trie(morceau, dossier, numero):
    """Trie un morceau en mémoire et l'écrit sur disque (une ligne = "clé<TAB>ligne CSV")."""
    morceau.sort(key=lambda element: element[0])
    chemin = os.path.join(dossier, f"morceau_{numero:04d}.tsv")
    with open(chemin, "w", encoding="utf-8") as f:
        for cle, ligne in morceau:
            f.write(f"{cle}\t{ligne}\n")
    return chemin


def relire_morceau(chemin):
    with open(chemin, encoding="utf-8") as f:
        for ligne in f:
            cle, brut = ligne.rstrip("\n").split("\t", 1)
            yield cle, brut


def tri_externe(chemin, entete, dossier_temporaire):
    """Tri externe (comme le "shuffle" de Hadoop/Spark), sans charger le fichier en mémoire :
      1. on découpe le fichier en morceaux de TAILLE_MORCEAU lignes, chacun trié puis écrit sur disque ;
      2. heapq.merge fusionne les morceaux triés en ne gardant qu'une ligne par morceau en mémoire.
    Renvoie un itérateur de (clé, ligne) dans l'ordre chronologique, et le nombre de morceaux."""
    morceau, chemins = [], []
    for element in lire_lignes(chemin, entete):
        morceau.append(element)
        if len(morceau) >= TAILLE_MORCEAU:
            chemins.append(ecrire_morceau_trie(morceau, dossier_temporaire, len(chemins)))
            morceau = []
    if morceau:
        chemins.append(ecrire_morceau_trie(morceau, dossier_temporaire, len(chemins)))
    lecteurs = [relire_morceau(c) for c in chemins]
    return heapq.merge(*lecteurs, key=lambda element: element[0]), len(chemins)


# ---------------------------------------------------------------------------
# Envoi dans Kafka
# ---------------------------------------------------------------------------
def creer_producteur():
    return Producer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "client.id": "replay-producer",
        "acks": "all",                # Kafka confirme seulement quand le message est bien écrit
        "enable.idempotence": True,   # pas de doublon si un envoi est réessayé après une erreur réseau
        "compression.type": "lz4",    # le JSON est très répétitif : ~5x moins de disque
        "linger.ms": 50,              # regroupe les messages en lots : meilleur débit
    })


def accuse_de_reception(erreur, message):
    """Appelé par Kafka pour chaque message : confirmé ou en erreur."""
    if erreur is not None:
        compteurs["erreurs"] += 1
        if compteurs["erreurs"] <= 5:
            print(f"ERREUR d'envoi : {erreur}", flush=True)
    else:
        compteurs["confirmes"] += 1


def envoyer(producteur, cle, message):
    valeur = json.dumps(message, separators=(",", ":")).encode("utf-8")
    while True:
        try:
            producteur.produce(TOPIC, key=cle.encode("utf-8"), value=valeur,
                               on_delivery=accuse_de_reception)
            break
        except BufferError:
            # File d'attente locale pleine : on laisse Kafka confirmer des messages, puis on réessaie
            producteur.poll(0.5)
    producteur.poll(0)  # traite les accusés de réception déjà arrivés


def verifier_topic(producteur):
    """Refuse de démarrer si le topic n'existe pas : sinon Kafka le créerait tout seul
    avec 1 partition et la rétention par défaut (7 jours), ce qui casserait le rejeu Kappa."""
    try:
        meta = producteur.list_topics(timeout=15)
    except KafkaException as e:
        sys.exit(f"Kafka injoignable sur {BOOTSTRAP_SERVERS} : {e}")
    if TOPIC not in meta.topics:
        sys.exit(f"Le topic '{TOPIC}' n'existe pas. Lancez d'abord scripts/start-ingestion.ps1")
    print(f"Topic {TOPIC} : {len(meta.topics[TOPIC].partitions)} partitions", flush=True)


# ---------------------------------------------------------------------------
# Rejeu
# ---------------------------------------------------------------------------
class Progression:
    """Affiche le débit : instantané (depuis le dernier affichage) et moyen (depuis le début)."""

    def __init__(self):
        self.debut = time.monotonic()
        self.repartir()

    def repartir(self):
        """Remet le chrono du débit instantané à zéro (après un tri, pendant lequel rien n'est envoyé)."""
        self.repere_temps = time.monotonic()
        self.repere_compte = compteurs["envoyes"]

    def afficher(self, fichier, moment):
        maintenant = time.monotonic()
        instantane = (compteurs["envoyes"] - self.repere_compte) / max(maintenant - self.repere_temps, 1e-9)
        moyen = compteurs["envoyes"] / max(maintenant - self.debut, 1e-9)
        self.repere_temps, self.repere_compte = maintenant, compteurs["envoyes"]
        print(f"[{compteurs['envoyes']:>10,}] {fichier[:20]:20s} | trafic du {moment} | "
              f"{instantane:>8,.0f} flux/s (moyenne {moyen:,.0f}) | "
              f"confirmés {compteurs['confirmes']:,} | erreurs {compteurs['erreurs']}",
              flush=True)


def rejouer_fichier(producteur, nom, horloge, progression):
    """Rejoue un fichier. Renvoie False si la limite LIMIT est atteinte."""
    chemin = os.path.join(DATA_DIR, nom)
    entete = lire_entete(chemin)
    a_des_ip = "Src IP" in entete   # seul le fichier du 20/02 a les colonnes IP
    jour_du_fichier = date_from_filename(nom)

    with tempfile.TemporaryDirectory(prefix="rejeu_", ignore_cleanup_errors=True) as dossier:
        print(f"\n=== {nom} ({len(entete)} colonnes, IP {'réelles' if a_des_ip else 'synthétiques'})",
              flush=True)
        t0 = time.monotonic()
        lignes_triees, nb_morceaux = tri_externe(chemin, entete, dossier)
        print(f"    tri externe : {nb_morceaux} morceau(x) en {time.monotonic() - t0:.0f} s", flush=True)

        horloge.reset()  # nouvelle journée : on recale l'horloge de rejeu
        progression.repartir()
        try:
            for cle, ligne in lignes_triees:
                message = dict(zip(entete, ligne.split(",")))   # colonnes du CSV, valeurs brutes (texte)
                moment = datetime.fromisoformat(cle)

                if a_des_ip:
                    ip_source = message["Src IP"]
                    message["src_ip_synthetic"] = False
                else:
                    ip_source = synthetic_src_ip(message["Label"], moment, ligne)
                    message["Src IP"] = ip_source
                    message["src_ip_synthetic"] = True

                # Respect du rythme réel (écart entre Timestamp / SPEEDUP).
                # Quelques lignes ont une date aberrante (1970) : on les envoie quand même
                # (Bronze doit être sans perte, Silver les mettra en quarantaine) mais sans attendre.
                if moment.date() == jour_du_fichier:
                    attente = horloge.delay(moment, time.monotonic())
                    if attente > 0:
                        time.sleep(attente)
                else:
                    compteurs["hors_journee"] += 1

                # Champs ajoutés par le producteur
                message["event_time"] = cle                     # Timestamp corrigé (24 h, ISO 8601)
                message["source_file"] = nom
                message["ingested_at"] = datetime.now(timezone.utc).isoformat(timespec="milliseconds")

                envoyer(producteur, ip_source, message)        # clé = IP source -> même partition
                compteurs["envoyes"] += 1

                if compteurs["envoyes"] % PROGRESSION_TOUTES_LES == 0:
                    progression.afficher(nom, cle)
                if LIMIT and compteurs["envoyes"] >= LIMIT:
                    return False
        finally:
            lignes_triees.close()  # ferme les morceaux temporaires avant leur suppression
    return True


def main():
    # "docker stop" envoie SIGTERM : on le transforme en sortie propre (le bloc finally vide la file)
    signal.signal(signal.SIGTERM, lambda signum, frame: sys.exit(0))

    fichiers = sort_files_by_date(f for f in os.listdir(DATA_DIR) if f.lower().endswith(".csv"))
    if not fichiers:
        sys.exit(f"Aucun CSV dans {DATA_DIR}")

    print(f"Rejeu de {len(fichiers)} fichier(s) vers {BOOTSTRAP_SERVERS} / {TOPIC} | "
          f"SPEEDUP={SPEEDUP:g} LIMIT={LIMIT or 'aucune'} MAX_SLEEP={MAX_SLEEP:g}s", flush=True)
    for f in fichiers:
        print(f"  - {f}", flush=True)

    producteur = creer_producteur()
    verifier_topic(producteur)
    horloge = ReplayClock(SPEEDUP, MAX_SLEEP)
    progression = Progression()

    try:
        for nom in fichiers:
            if not rejouer_fichier(producteur, nom, horloge, progression):
                print(f"\nLimite LIMIT={LIMIT} atteinte.", flush=True)
                break
    except KeyboardInterrupt:
        print("\nInterrompu par l'utilisateur.", flush=True)
    finally:
        # On attend que Kafka ait confirmé tous les messages encore en file d'attente
        restants = producteur.flush(60)
        duree = time.monotonic() - progression.debut
        print("\n=== Bilan du rejeu")
        print(f"  messages envoyés   : {compteurs['envoyes']:,}")
        print(f"  confirmés par Kafka: {compteurs['confirmes']:,}")
        print(f"  erreurs            : {compteurs['erreurs']} (non confirmés : {restants})")
        print(f"  lignes ignorées    : {compteurs['entetes']} en-têtes répétés, "
              f"{compteurs['invalides']} lignes invalides")
        print(f"  dates aberrantes   : {compteurs['hors_journee']} (envoyées sans attente)")
        print(f"  durée              : {duree:,.1f} s, débit moyen "
              f"{compteurs['envoyes'] / max(duree, 1e-9):,.0f} flux/s", flush=True)

    if compteurs["erreurs"] or restants:
        sys.exit(1)


if __name__ == "__main__":
    main()
