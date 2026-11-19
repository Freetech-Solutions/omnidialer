# -*- coding: utf-8 -*-

import hashlib
from hmac import compare_digest

from flask import Flask, jsonify, make_response, redirect, request, render_template, session, url_for

from dialer.multichannel import GearmanDialer, DialerJobError

from settings.default import OML_INTERNAL_SECRET, WEBSOCKET_SERVER

SYNC_OMNILEADS_TRUE_VALUES = {'1', 'true', 't', 'yes', 'y', 'on'}


def _normalize_sync_omnileads(value):
    """Normalize sync-omnileads parameter values to a boolean."""
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    if isinstance(value, bytes):
        value = value.decode('utf-8', errors='ignore')
    if isinstance(value, str):
        normalized = value.strip().lower()
        return normalized in SYNC_OMNILEADS_TRUE_VALUES
    return bool(value)


app = Flask(__name__)
# Derivada del secret interno: no requiere otra variable y rotar el secret invalida las sesiones
app.secret_key = hashlib.sha256(b'omnidialer-admin:' + OML_INTERNAL_SECRET.encode()).hexdigest()
app.config.update(
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE='Lax',
)

DIALER = GearmanDialer


@app.errorhandler(DialerJobError)
def handle_dialer_job_error(error):
    """Return a clear error response when a dialer worker job fails.

    Avoids the opaque HTTP 500 caused by decoding a None result and surfaces
    the failure as a 502 (the upstream worker failed). The root cause is
    available in the handle-campaign worker logs.
    """
    return jsonify({'error': str(error)}), 502

# TODO: pass a parameter called 'type' for dispatch to
# the class linked to that kind of a campaing (voip, email, Whatsapp, Telegram, SMS, etc)


@app.route('/create-campaign/<id_campaign>', methods=['POST'])
def create_campaign(id_campaign):
    strategy = request.get_json().get('contact-strategy', [])
    prefix = request.get_json().get('prefix')
    if prefix == []:
        prefix = None
    return DIALER.create_campaign(id_campaign, strategy, prefix)


@app.route('/edit-campaign/<id_campaign>', methods=['POST'])
def edit_campaign(id_campaign):
    strategy = request.get_json().get('contact-strategy', [])
    return DIALER.edit_campaign(id_campaign, strategy)


@app.route('/start-campaign/<id_campaign>', methods=['POST'])
def start_campaign(id_campaign):
    sync_omnileads = _normalize_sync_omnileads(request.form.get('sync-omnileads'))
    return DIALER.start_campaign(id_campaign, sync_omnileads=sync_omnileads)


@app.route('/stop-campaign/<id_campaign>', methods=['POST'])
def stop_campaign(id_campaign):
    sync_omnileads = _normalize_sync_omnileads(request.form.get('sync-omnileads'))
    return DIALER.stop_campaign(id_campaign, sync_omnileads=sync_omnileads)


@app.route('/pause-campaign/<id_campaign>', methods=['POST'])
def pause_campaign(id_campaign):
    sync_omnileads = _normalize_sync_omnileads(request.form.get('sync-omnileads'))
    return DIALER.pause_campaign(id_campaign, sync_omnileads=sync_omnileads)


@app.route('/resume-campaign/<id_campaign>', methods=['POST'])
def resume_campaign(id_campaign):
    return DIALER.resume_campaign(id_campaign)


@app.route('/delete-campaign/<id_campaign>', methods=['POST'])
def delete_campaign(id_campaign):
    return DIALER.delete_campaign(id_campaign)


@app.route('/add-incidence-rule-disposition/<id_campaign>', methods=['POST'])
def add_incidence_rule_disposition(id_campaign):
    id_contact = request.get_json().get('id_contact', -1)
    disposition_option = request.get_json().get('disposition_option', -1)
    return DIALER.add_incidence_rule_disposition(id_campaign, disposition_option, id_contact)


@app.route('/create-incidence-rule/<id_campaign>', methods=['POST'])
def create_incidence_rule(id_campaign):
    json_value = request.get_json()
    id_rule = json_value.get('id', -1)
    type_rule = json_value.get('type', -1)
    status = json_value.get('status', -1)
    status_custom = json_value.get('status_custom', "")
    disposition_option_id = json_value.get('disposition_option_id', -1)
    max_attempt = json_value.get('max_attempt', -1)
    retry_later = json_value.get('retry_later', -1)
    mode = json_value.get('in_mode', -1)
    return DIALER.create_incidence_rule(
        id_campaign, id_rule, status, status_custom, max_attempt,
        retry_later, mode, disposition_option_id, type_rule
    )


@app.route('/delete-incidence-rule/<id_campaign>', methods=['POST'])
def delete_incidence_rule(id_campaign):
    json_value = request.get_json()
    id_rule = json_value.get('id')
    type_rule = json_value.get('type')
    return DIALER.delete_incidence_rule(
        id_campaign, id_rule, type_rule
    )


@app.route('/update-incidence-rule/<id_campaign>', methods=['POST'])
def update_incidence_rule(id_campaign):
    json_value = request.get_json()
    id_rule = json_value.get('id', -1)
    type_rule = json_value.get('type', -1)
    status = json_value.get('status', -1)
    status_custom = json_value.get('status_custom', "")
    disposition_option_id = json_value.get('disposition_option_id', -1)
    max_attempt = json_value.get('max_attempt', -1)
    retry_later = json_value.get('retry_later', -1)
    mode = json_value.get('in_mode', -1)
    return DIALER.update_incidence_rule(
        id_campaign, id_rule, status, status_custom, max_attempt,
        retry_later, mode, disposition_option_id, type_rule
    )


@app.route('/add-agenda/<id_campaign>', methods=['POST'])
def add_agenda(id_campaign):
    datetime_agenda = request.get_json().get('datetime', '')
    campaign_name = request.get_json().get('campaign_name', '')
    phone_number = request.get_json().get('phone_number', '')
    id_contact = request.get_json().get('id_contact', '')
    return DIALER.add_agenda(id_campaign, id_contact, campaign_name, datetime_agenda, phone_number)


@app.route('/change-database/<id_campaign>', methods=['POST'])
def change_database(id_campaign):
    return DIALER.change_database(id_campaign)


@app.route('/add_amd_event', methods=['POST'])
def add_amd_event():
    data = request.get_json()
    return DIALER.add_amd_event(data)


# HTMX endpoints & UI related code
app.jinja_env.globals['WEBSOCKET_SERVER'] = f"{WEBSOCKET_SERVER.rstrip('/')}/{OML_INTERNAL_SECRET}"


def _is_admin_path(path):
    return path == '/' or path.startswith('/htmx/')


def _is_valid_secret(secret):
    if not OML_INTERNAL_SECRET or not secret:
        return False
    return compare_digest(secret.encode(), OML_INTERNAL_SECRET.encode())


@app.before_request
def require_admin_login():
    """La vista admin requiere login con OML_INTERNAL_SECRET. Las rutas API no se tocan."""
    if not _is_admin_path(request.path) or session.get('authenticated'):
        return None
    if request.headers.get('HX-Request'):
        response = make_response('', 401)
        response.headers['HX-Redirect'] = url_for('login')
        return response
    return redirect(url_for('login'))


@app.route('/login', methods=['GET', 'POST'])
def login():
    error = None
    if request.method == 'POST':
        if _is_valid_secret(request.form.get('secret', '')):
            session.clear()
            session['authenticated'] = True
            return redirect(url_for('index'))
        error = 'Invalid secret'
    return render_template('login.html', error=error), (401 if error else 200)


@app.route('/logout')
def logout():
    session.clear()
    return redirect(url_for('login'))


# TODO: move this endpoint to the workers
@app.route('/')
def index():
    return render_template('index.html')


@app.route('/htmx/init')
def init():
    """Renders the initial data of the campaigns, on the first load of the web page"""
    return DIALER.render_template({'type': 'init'})


@app.route('/htmx/stats/<id_campaign>')
def stats(id_campaign):
    """Renders the initial data of the campaigns, on the first load of the web page"""
    return DIALER.render_template(
        {'type': 'stats', 'id_campaign': id_campaign}
    )


@app.route('/htmx/stats/inner/<id_campaign>')
def stats_inner(id_campaign):
    """Renders the campaign counters block (auto-refresh poll from the stats modal)"""
    return DIALER.render_template(
        {'type': 'stats_inner', 'id_campaign': id_campaign}
    )


@app.route('/htmx/pacing/<id_campaign>')
def pacing_stats(id_campaign):
    """Renders the predictive pacing metrics of a campaign (poll from the stats modal)"""
    return DIALER.render_template(
        {'type': 'pacing', 'id_campaign': id_campaign}
    )


@app.route('/htmx/manage-dialer/', methods=['POST'])
def manage_dialer():
    action = request.form.get('action')
    return DIALER.manage_dialer(action)


if __name__ == '__main__':
    app.run(host='0.0.0.0', port=1440, debug=False)  # Usar debug=True para dev
