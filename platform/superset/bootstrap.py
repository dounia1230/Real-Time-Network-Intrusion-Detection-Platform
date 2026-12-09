"""Provision actual Superset datasets, charts, dashboard and scoped user roles."""
import json
import os
import time
from urllib.parse import quote

from superset.app import create_app
from superset import db, security_manager


app = create_app()
with app.app_context():
    from superset.models.core import Database
    from superset.connectors.sqla.models import SqlaTable
    from superset.models.slice import Slice
    from superset.models.dashboard import Dashboard
    for name, role, key in (("admin", "Admin", "SUPERSET_ADMIN_PASSWORD"),
                            ("soc", "Alpha", "SUPERSET_SOC_PASSWORD"),
                            ("reader", "Gamma", "SUPERSET_READER_PASSWORD")):
        if not security_manager.find_user(username=name):
            security_manager.add_user(name, name, "SOC", f"{name}@soc.local", security_manager.find_role(role), os.environ[key])
    admin = security_manager.find_user(username="admin")
    database = db.session.query(Database).filter_by(database_name="SOC Serving").one_or_none()
    uri = "postgresql+psycopg2://dashboard_reader:" + quote(os.environ["READER_PASSWORD"], safe="") + "@platform-db:5432/serving"
    if database is None:
        database = Database(database_name="SOC Serving", sqlalchemy_uri=uri, expose_in_sqllab=False)
        db.session.add(database)
        db.session.flush()
    db.session.commit()
    specifications = [
        ("alerts_per_minute", "Alertes par minute", "echarts_timeseries_line", {
            "x_axis": "minute", "granularity_sqla": "minute", "time_grain_sqla": "PT1M",
            "metrics": [{"expressionType": "SQL", "sqlExpression": "SUM(alert_count)", "label": "Alertes"}], "groupby": []}),
        ("asset_risk", "Actifs à prioriser — risque pondéré", "echarts_timeseries_bar", {
            "x_axis": "asset_hostname", "metrics": [{"expressionType": "SQL", "sqlExpression": "SUM(risk_score)", "label": "Risque pondéré"}],
            "groupby": ["asset_hostname"], "orientation": "horizontal"}),
        ("attack_types", "Répartition des attaques prédites", "pie", {
            "groupby": ["prediction_attack_type"], "metric": {"expressionType": "SQL", "sqlExpression": "SUM(alert_count)", "label": "Alertes"}}),
        ("model_summary", "Taux de faux positifs — test temporel", "big_number_total", {
            "metric": {"expressionType": "SQL", "sqlExpression": "MAX(test_false_positive_rate)", "label": "FPR test"}, "y_axis_format": ".2%"}),
        ("model_per_class", "Évaluation par classe — support du test", "table", {
            "query_mode": "raw", "all_columns": ["attack_type", "support", "precision", "recall", "f1", "evaluated"], "row_limit": 100}),
        ("quality_metrics", "Qualité des sources", "table", {
            "query_mode": "raw", "all_columns": ["table_name", "received", "valid", "rejected", "success_rate"]}),
    ]
    datasets, charts = {}, []
    for table_name, title, viz_type, options in specifications:
        table = db.session.query(SqlaTable).filter_by(table_name=table_name, schema="analytics", database_id=database.id).one_or_none()
        if table is None:
            table = SqlaTable(table_name=table_name, schema="analytics", database=database, owners=[admin])
            db.session.add(table)
            db.session.flush()
            db.session.commit()
        for attempt in range(120):
            try:
                table.fetch_metadata()
                if table.columns:
                    break
            except Exception:
                db.session.rollback()
            time.sleep(5)
        else:
            raise RuntimeError(f"Serving table analytics.{table_name} is not ready")
        params = {"datasource": f"{table.id}__table", "viz_type": viz_type,
                  "time_range": "No filter", "row_limit": 10000, "adhoc_filters": [], "show_legend": True, **options}
        chart = db.session.query(Slice).filter_by(slice_name=title).one_or_none()
        if chart is None:
            chart = Slice(slice_name=title, datasource_id=table.id, datasource_type="table", viz_type=viz_type, owners=[admin])
            db.session.add(chart)
        chart.params = json.dumps(params)
        chart.description = "Données labellisées/rejouées. Les alertes sont des prédictions ; les métriques de test concernent les classes avec support."
        db.session.flush()
        charts.append(chart)
        datasets[table_name] = table
    dashboard = db.session.query(Dashboard).filter_by(slug="soc").one_or_none()
    if dashboard is None:
        dashboard = Dashboard(dashboard_title="SOC — Détection d'intrusions", slug="soc", owners=[admin], published=True)
        db.session.add(dashboard)
    dashboard.slices = charts
    layout = {"DASHBOARD_VERSION_KEY": "v2", "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
              "GRID_ID": {"id": "GRID_ID", "type": "GRID", "children": []}}
    for index in range(0, len(charts), 2):
        row_id = f"ROW-{index}"
        children = []
        for chart in charts[index:index + 2]:
            chart_id = f"CHART-{chart.id}"
            layout[chart_id] = {"id": chart_id, "type": "CHART", "parents": ["ROOT_ID", "GRID_ID", row_id],
                                "children": [], "meta": {"chartId": chart.id, "width": 6, "height": 50, "sliceName": chart.slice_name}}
            children.append(chart_id)
        layout[row_id] = {"id": row_id, "type": "ROW", "parents": ["ROOT_ID", "GRID_ID"], "children": children, "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        layout["GRID_ID"]["children"].append(row_id)
    dashboard.position_json = json.dumps(layout)
    dashboard.json_metadata = json.dumps({"refresh_frequency": 30, "color_scheme": "supersetColors", "expanded_slices": {}})
    db.session.commit()
    # Gamma receives only the sanitized datasets. No raw SOC or Delta connection exists here.
    gamma = security_manager.find_role("Gamma")
    for table in datasets.values():
        permission = security_manager.find_permission_view_menu("datasource_access", table.get_perm())
        if permission and permission not in gamma.permissions:
            gamma.permissions.append(permission)
    db.session.commit()
    print(f"Superset provisioned: /superset/dashboard/soc/ ({len(charts)} charts).", flush=True)
