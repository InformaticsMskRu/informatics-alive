from flask import Blueprint, Response

from rmatics import metrics

metrics_blueprint = Blueprint('metrics', __name__)


@metrics_blueprint.route('/metrics')
def export_metrics():
    return Response(metrics.render(), mimetype='text/plain; version=0.0.4')
