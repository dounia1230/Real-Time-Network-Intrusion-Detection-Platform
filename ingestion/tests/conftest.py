# Permet aux tests d'importer replay_utils (qui est dans le dossier parent ingestion/)
import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
