-- Run these statements in a Spark SQL session with Delta configured.
CREATE OR REPLACE TEMP VIEW gold_cube
USING DELTA OPTIONS (path '/lakehouse/gold/default/cube');
CREATE OR REPLACE TEMP VIEW gold_features
USING DELTA OPTIONS (path '/lakehouse/gold/default/features');

SELECT time_grain, SUM(flow_count) AS flows, SUM(byte_count) AS bytes,
       SUM(packet_count) AS packets, SUM(labelled_attack_count) AS labelled_attacks
FROM gold_cube GROUP BY time_grain;

SELECT bucket_start, attack_type, SUM(flow_count) AS flows
FROM gold_cube WHERE time_grain = 'minute'
GROUP BY bucket_start, attack_type ORDER BY bucket_start, flows DESC;

SELECT asset_id, asset_criticality, SUM(labelled_attack_count) AS labelled_attack_flows
FROM gold_cube WHERE time_grain = 'day' AND asset_id IS NOT NULL
GROUP BY asset_id, asset_criticality ORDER BY labelled_attack_flows DESC;

-- Targets are labels from the dataset. These are not prediction/alert counts.
SELECT target_attack_type, ip_aggregates_available, COUNT(*) AS flows
FROM gold_features GROUP BY target_attack_type, ip_aggregates_available;
