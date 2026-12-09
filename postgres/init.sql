-- =============================================================================
-- Base "soc" : référentiel du SOC (source du CDC Debezium)
-- Exécuté automatiquement au PREMIER démarrage du conteneur postgres
-- (pour le rejouer : docker compose down -v, puis relancer).
-- Les noms de personnes sont fictifs.
-- =============================================================================

-- ---------------------------------------------------------------------------
-- Inventaire des machines (actifs) de l'entreprise
-- ---------------------------------------------------------------------------
CREATE TABLE assets (
    asset_id     SERIAL       PRIMARY KEY,
    hostname     VARCHAR(64)  NOT NULL UNIQUE,
    ip           VARCHAR(15)  NOT NULL UNIQUE,     -- ex : 172.31.69.25
    subnet       VARCHAR(18)  NOT NULL,            -- ex : 172.31.69.0/24
    role         VARCHAR(40)  NOT NULL,            -- serveur web, base de données, poste...
    owner_name   VARCHAR(100),                     -- responsable (donnée personnelle)
    owner_team   VARCHAR(60),
    criticality  SMALLINT     NOT NULL CHECK (criticality BETWEEN 1 AND 4),  -- 4 = vital
    updated_at   TIMESTAMPTZ  NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- Tickets d'incident ouverts par les analystes du SOC
-- ---------------------------------------------------------------------------
CREATE TABLE incidents (
    incident_id  SERIAL       PRIMARY KEY,
    asset_id     INTEGER      NOT NULL REFERENCES assets (asset_id),
    attack_type  VARCHAR(60)  NOT NULL,            -- ex : DDoS attacks-LOIC-HTTP
    severity     VARCHAR(10)  NOT NULL CHECK (severity IN ('faible', 'moyenne', 'haute', 'critique')),
    status       VARCHAR(10)  NOT NULL DEFAULT 'ouvert' CHECK (status IN ('ouvert', 'en cours', 'clos')),
    analyst      VARCHAR(100),                     -- analyste (donnée personnelle)
    opened_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    closed_at    TIMESTAMPTZ
);

-- ---------------------------------------------------------------------------
-- updated_at se met à jour tout seul à chaque UPDATE sur assets
-- ---------------------------------------------------------------------------
CREATE FUNCTION set_updated_at() RETURNS trigger AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_assets_updated_at
    BEFORE UPDATE ON assets
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- ---------------------------------------------------------------------------
-- REPLICA IDENTITY FULL : PostgreSQL écrit dans son journal (WAL) la ligne
-- COMPLÈTE d'avant modification. Debezium peut alors remplir le champ "before"
-- des UPDATE et DELETE (sinon "before" serait vide ou ne contiendrait que la clé).
-- ---------------------------------------------------------------------------
ALTER TABLE assets    REPLICA IDENTITY FULL;
ALTER TABLE incidents REPLICA IDENTITY FULL;

-- ---------------------------------------------------------------------------
-- Machines de départ. Les IP sont celles du réseau victime de CSE-CIC-IDS2018
-- (les plus fréquentes en destination dans le fichier du 20/02), pour que la
-- jointure flux <-> actifs fonctionne sur les vraies données.
-- ---------------------------------------------------------------------------
INSERT INTO assets (hostname, ip, subnet, role, owner_name, owner_team, criticality) VALUES
    ('dns-01',          '172.31.0.2',    '172.31.0.0/24',  'serveur DNS',      'Karim Alaoui',     'Infrastructure', 4),
    ('web-01',          '172.31.69.25',  '172.31.69.0/24', 'serveur web',      'Salma Bennani',    'Web',            4),
    ('db-01',           '172.31.69.30',  '172.31.69.0/24', 'base de données',  'Youssef Tazi',     'Données',        4),
    ('mail-01',         '172.31.69.40',  '172.31.69.0/24', 'serveur mail',     'Karim Alaoui',     'Infrastructure', 3),
    ('pc-direction-01', '172.31.67.89',  '172.31.67.0/24', 'poste de travail', 'Nadia Chraibi',    'Direction',      3),
    ('pc-compta-01',    '172.31.64.103', '172.31.64.0/24', 'poste de travail', 'Omar Idrissi',     'Comptabilité',   2),
    ('pc-rh-01',        '172.31.64.113', '172.31.64.0/24', 'poste de travail', 'Imane Berrada',    'RH',             2),
    ('pc-dev-01',       '172.31.65.47',  '172.31.65.0/24', 'poste de travail', 'Mehdi Lahlou',     'Développement',  1),
    ('pc-dev-02',       '172.31.66.40',  '172.31.66.0/24', 'poste de travail', 'Sara Fassi',       'Développement',  1),
    ('pc-support-01',   '172.31.67.83',  '172.31.67.0/24', 'poste de travail', 'Hamza Benjelloun', 'Support',        1);

-- Quelques incidents historiques
INSERT INTO incidents (asset_id, attack_type, severity, status, analyst, opened_at, closed_at) VALUES
    (2, 'DDoS attacks-LOIC-HTTP', 'critique', 'clos',     'Analyste SOC 1', now() - interval '2 days',    now() - interval '1 day'),
    (2, 'SSH-Bruteforce',         'haute',    'en cours', 'Analyste SOC 2', now() - interval '3 hours',   NULL),
    (6, 'Infilteration',          'moyenne',  'ouvert',   'Analyste SOC 1', now() - interval '30 minutes', NULL);
