"""Tests des fonctions pures du producteur de rejeu (lancer : pytest ingestion/tests)."""
import ipaddress
import random
from datetime import date, datetime, timedelta

import pytest

from replay_utils import (
    ReplayClock,
    date_from_filename,
    is_benign,
    is_repeated_header,
    parse_timestamp,
    sort_files_by_date,
    synthetic_src_ip,
)

# Les 10 vrais noms de fichiers (dont la faute "Thuesday")
VRAIS_FICHIERS = [
    "Friday-02-03-2018_TrafficForML_CICFlowMeter.csv",
    "Friday-16-02-2018_TrafficForML_CICFlowMeter.csv",
    "Friday-23-02-2018_TrafficForML_CICFlowMeter.csv",
    "Thuesday-20-02-2018_TrafficForML_CICFlowMeter.csv",
    "Thursday-01-03-2018_TrafficForML_CICFlowMeter.csv",
    "Thursday-15-02-2018_TrafficForML_CICFlowMeter.csv",
    "Thursday-22-02-2018_TrafficForML_CICFlowMeter.csv",
    "Wednesday-14-02-2018_TrafficForML_CICFlowMeter.csv",
    "Wednesday-21-02-2018_TrafficForML_CICFlowMeter.csv",
    "Wednesday-28-02-2018_TrafficForML_CICFlowMeter.csv",
]


# --------------------------------------------------------------------------
# Tri des fichiers par date
# --------------------------------------------------------------------------
def test_date_extraite_du_nom_meme_avec_faute_de_frappe():
    assert date_from_filename("Thuesday-20-02-2018_TrafficForML_CICFlowMeter.csv") == date(2018, 2, 20)


def test_tri_chronologique_et_non_alphabetique():
    melanges = VRAIS_FICHIERS[:]
    random.Random(42).shuffle(melanges)
    dates = [date_from_filename(f) for f in sort_files_by_date(melanges)]
    assert dates == sorted(dates)
    assert sort_files_by_date(melanges)[0].startswith("Wednesday-14-02-2018")
    assert sort_files_by_date(melanges)[-1].startswith("Friday-02-03-2018")


def test_le_fichier_du_20_02_est_a_sa_place():
    ordre = sort_files_by_date(VRAIS_FICHIERS)
    assert ordre[3].startswith("Thuesday-20-02-2018")


def test_nom_sans_date_refuse():
    with pytest.raises(ValueError):
        sort_files_by_date(["echantillon.csv"])


# --------------------------------------------------------------------------
# Lecture du Timestamp (format 12 h sans AM/PM dans les CSV)
# --------------------------------------------------------------------------
def test_timestamp_du_matin_inchange():
    assert parse_timestamp("14/02/2018 10:32:05") == datetime(2018, 2, 14, 10, 32, 5)


def test_timestamp_de_l_apres_midi_corrige():
    # DoS-Hulk du 16/02 : 13:45 dans la doc officielle, "01:45" dans le CSV
    assert parse_timestamp("16/02/2018 01:45:00") == datetime(2018, 2, 16, 13, 45, 0)


@pytest.mark.parametrize(
    "texte, heure_attendue",
    [
        ("20/02/2018 08:00:00", 8),    # début de la capture
        ("20/02/2018 11:59:59", 11),
        ("20/02/2018 12:30:00", 12),   # midi reste midi
        ("20/02/2018 01:00:00", 13),
        ("20/02/2018 07:59:59", 19),
        ("20/02/2018 15:00:00", 15),   # déjà en 24 h : inchangé
    ],
)
def test_limites_de_la_correction(texte, heure_attendue):
    assert parse_timestamp(texte).hour == heure_attendue


def test_le_jour_et_le_mois_ne_sont_pas_inverses():
    # format dd/mm/yyyy : 02/03 = 2 mars, pas 3 février
    assert parse_timestamp("02/03/2018 10:00:00").date() == date(2018, 3, 2)


@pytest.mark.parametrize("texte", ["", "Timestamp", "2018-02-14 10:00:00", "32/02/2018 10:00:00"])
def test_timestamp_invalide(texte):
    with pytest.raises(ValueError):
        parse_timestamp(texte)


# --------------------------------------------------------------------------
# En-têtes répétés et labels
# --------------------------------------------------------------------------
def test_entete_repete_detecte():
    assert is_repeated_header("Label")
    assert not is_repeated_header("Benign")


def test_is_benign_insensible_a_la_casse():
    assert is_benign("Benign") and is_benign("BENIGN") and is_benign(" benign ")
    assert not is_benign("DoS attacks-Hulk")


# --------------------------------------------------------------------------
# IP source synthétique
# --------------------------------------------------------------------------
T = datetime(2018, 2, 16, 13, 45, 10)


def test_ip_benigne_interne_en_172_31_64():
    ip = synthetic_src_ip("Benign", T, "80,6,16/02/2018 01:45:10,123")
    assert ipaddress.ip_address(ip) in ipaddress.ip_network("172.31.64.0/24")
    assert not ip.endswith(".0") and not ip.endswith(".255")


def test_ip_benigne_stable_et_repartie():
    lignes = [f"443,6,16/02/2018 01:45:10,{i}" for i in range(2000)]
    ips = [synthetic_src_ip("Benign", T, ligne) for ligne in lignes]
    # même ligne -> même IP (déterministe, y compris entre deux exécutions)
    assert ips == [synthetic_src_ip("Benign", T, ligne) for ligne in lignes]
    # le trafic bénin est réparti sur beaucoup de machines, pas une seule
    assert len(set(ips)) > 200


def test_ip_attaquant_dans_la_plage_de_test():
    ip = synthetic_src_ip("DoS attacks-Hulk", T, "ligne")
    assert ipaddress.ip_address(ip) in ipaddress.ip_network("198.18.0.0/15")


def test_ip_attaquant_une_par_type_et_par_minute():
    meme_minute = synthetic_src_ip("DoS attacks-Hulk", T.replace(second=59), "autre ligne")
    assert synthetic_src_ip("DoS attacks-Hulk", T, "ligne") == meme_minute
    minute_suivante = synthetic_src_ip("DoS attacks-Hulk", T + timedelta(minutes=1), "ligne")
    assert synthetic_src_ip("DoS attacks-Hulk", T, "ligne") != minute_suivante
    autre_attaque = synthetic_src_ip("SSH-Bruteforce", T, "ligne")
    assert synthetic_src_ip("DoS attacks-Hulk", T, "ligne") != autre_attaque


# --------------------------------------------------------------------------
# Horloge de rejeu (on passe l'heure "now" à la main : pas besoin d'attendre)
# --------------------------------------------------------------------------
def test_premier_flux_part_tout_de_suite():
    horloge = ReplayClock(speedup=60, max_sleep=5)
    assert horloge.delay(T, now=1000.0) == 0


def test_ecart_divise_par_speedup():
    horloge = ReplayClock(speedup=60, max_sleep=5)
    horloge.delay(T, now=1000.0)
    # 60 s de trafic plus tard, à x60 -> 1 s d'attente
    assert horloge.delay(T + timedelta(seconds=60), now=1000.0) == pytest.approx(1.0)


def test_le_temps_de_traitement_est_deduit():
    horloge = ReplayClock(speedup=60, max_sleep=5)
    horloge.delay(T, now=1000.0)
    # on a déjà passé 0,4 s à traiter : il ne reste que 0,6 s à attendre
    assert horloge.delay(T + timedelta(seconds=60), now=1000.4) == pytest.approx(0.6)


def test_pas_d_attente_si_le_producteur_est_en_retard():
    horloge = ReplayClock(speedup=60, max_sleep=5)
    horloge.delay(T, now=1000.0)
    assert horloge.delay(T + timedelta(seconds=60), now=1003.0) == 0


def test_flux_de_la_meme_seconde_sans_attente():
    horloge = ReplayClock(speedup=60, max_sleep=5)
    horloge.delay(T, now=1000.0)
    assert horloge.delay(T, now=1000.0) == 0


def test_grand_trou_plafonne_a_max_sleep_puis_horloge_recalee():
    horloge = ReplayClock(speedup=60, max_sleep=5)
    horloge.delay(T, now=1000.0)
    # 2 h sans trafic -> 120 s à x60, plafonné à 5 s
    assert horloge.delay(T + timedelta(hours=2), now=1000.0) == 5
    # après la pause, l'horloge est recalée : le flux suivant (+60 s) attend 1 s de plus
    assert horloge.delay(T + timedelta(hours=2, seconds=60), now=1005.0) == pytest.approx(1.0)


def test_speedup_zero_pas_d_attente():
    horloge = ReplayClock(speedup=0, max_sleep=5)
    horloge.delay(T, now=1000.0)
    assert horloge.delay(T + timedelta(hours=1), now=1000.0) == 0


def test_reset_au_changement_de_fichier():
    horloge = ReplayClock(speedup=60, max_sleep=5)
    horloge.delay(T, now=1000.0)
    horloge.reset()
    # nouveau fichier (le lendemain) : le premier flux repart tout de suite
    assert horloge.delay(T + timedelta(days=1), now=1500.0) == 0
