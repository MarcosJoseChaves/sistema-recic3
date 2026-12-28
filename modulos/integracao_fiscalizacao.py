"""Composição opt-in do módulo completo, sem startup de banco ou serviços externos."""
import hmac
import secrets

from flask import abort, current_app, request, session
from flask_login import login_required


def configurar_gestao_contratual(app, conectar_banco, exigir_admin):
    app.config.setdefault('FISCALIZACAO_CONTRATOS_ENABLED', False)
    app.config.setdefault('FISCALIZACAO_CONTRATOS_WRITE_ENABLED', False)
    if app.config['FISCALIZACAO_CONTRATOS_ENABLED'] is not True:
        return False

    from .fiscalizacao_contratos import criar_blueprint_fiscalizacao
    bp = criar_blueprint_fiscalizacao(conectar_banco)

    def fc_csrf_token():
        token = session.get('_fc_csrf_token')
        if not isinstance(token, str) or len(token) != 64:
            token = secrets.token_hex(32)
            session['_fc_csrf_token'] = token
        return token

    app.jinja_env.globals['fc_csrf_token'] = fc_csrf_token

    @bp.before_request
    def verificar_flag():
        if current_app.config.get('FISCALIZACAO_CONTRATOS_ENABLED') is not True:
            abort(404)
        if request.method not in {'GET', 'HEAD', 'OPTIONS'}:
            if current_app.config.get('FISCALIZACAO_CONTRATOS_WRITE_ENABLED') is not True:
                abort(404)

    @bp.before_request
    @login_required
    def verificar_admin():
        try:
            bloqueio = exigir_admin()
        except Exception:
            current_app.logger.warning('Gestão contratual: autorização indisponível.')
            abort(403)
        if bloqueio is not None:
            return bloqueio
        if request.method not in {'GET', 'HEAD', 'OPTIONS'}:
            esperado = session.get('_fc_csrf_token')
            recebido = request.form.get('csrf_token') or request.headers.get('X-CSRFToken')
            if (not isinstance(esperado, str) or not isinstance(recebido, str)
                    or not hmac.compare_digest(esperado, recebido)):
                abort(400, 'Token de formulário inválido; recarregue a página.')

    @bp.after_request
    def nao_armazenar(response):
        response.headers['Cache-Control'] = 'no-store'
        return response

    app.register_blueprint(bp, url_prefix='/fiscalizacao-contratos')
    return True
