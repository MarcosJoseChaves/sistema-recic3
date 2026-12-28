"""Composição F02/F03 no namespace ADMIN, separada da gestão contratual."""
import calendar
import re
from datetime import date, datetime

from flask import Blueprint, abort, current_app, render_template, request

from .consulta import criar_servicos
from modulos.fiscalizacao_contratos.permissions import admin_required


def data_valida(value):
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(value) if isinstance(value, str) else None
    except ValueError:
        return None


def criar_blueprint_admin_contratos(conectar_banco, exigir_admin):
    bp = Blueprint('admin_contratos', __name__)

    @bp.before_request
    def verificar_ativacao():
        if (current_app.config.get('ADMIN_PORTAL_ENABLED') is not True
                or current_app.config.get('ADMIN_CONTRATOS_ENABLED') is not True):
            abort(404)

    @bp.after_request
    def nao_armazenar(response):
        response.headers['Cache-Control'] = 'no-store'
        return response

    @bp.app_template_filter('fc_data_consulta')
    def formatar_data(value):
        valid = data_valida(value)
        return valid.strftime('%d/%m/%Y') if valid else 'Indisponível'

    def consultar(contrato_id=None):
        try:
            bloqueio = exigir_admin()
        except Exception:
            current_app.logger.warning('F02: autorização administrativa indisponível.')
            abort(403)
        if bloqueio is not None:
            return bloqueio
        periodo = request.args.get('periodo', date.today().strftime('%Y-%m'))
        if not re.fullmatch(r'[0-9]{4}-(0[1-9]|1[0-2])', periodo):
            abort(400, 'Período inválido; use AAAA-MM.')
        try:
            inicio = date.fromisoformat(periodo + '-01')
            fim = inicio.replace(day=calendar.monthrange(inicio.year, inicio.month)[1])
        except ValueError:
            abort(400, 'Período inválido.')
        busca = request.args.get('busca', '').strip()
        if len(busca) > 200:
            abort(400, 'Busca limitada a 200 caracteres.')
        fontes = dict(contratos=None, aditivos=None, fiscalizacoes=None, ocorrencias=None)
        contrato = None
        responsaveis = None
        try:
            servicos = criar_servicos(conectar_banco)
        except Exception:
            current_app.logger.warning('F02: dependências de consulta indisponíveis.')
            servicos = {}

        def ler(nome, funcao):
            try:
                return funcao()
            except Exception:
                current_app.logger.warning('F02: fonte %s indisponível.', nome)
                return None

        if servicos:
            if contrato_id is not None:
                from modulos.fiscalizacao_contratos.services.contratos_service import ContratoNaoEncontradoError
                if contrato_id <= 0:
                    abort(404)
                try:
                    contrato, responsaveis = servicos['contratos'].obter(contrato_id)
                    fontes['contratos'] = [contrato]
                except ContratoNaoEncontradoError:
                    abort(404)
                except Exception:
                    current_app.logger.warning('F02: contrato indisponível.')
            else:
                fontes['contratos'] = ler('contratos', lambda: servicos['contratos'].listar(busca=busca, status_ativo='todos'))
            fontes['aditivos'] = ler('aditivos', lambda: servicos['aditivos'].listar(
                busca=busca if contrato_id is None else '', status_ativo='todos', contrato_id=contrato_id))
            fontes['fiscalizacoes'] = ler('fiscalizacoes', lambda: servicos['fiscalizacoes'].listar(
                busca=busca if contrato_id is None else '', filtros=dict(
                    contrato_id=contrato_id, data_inicio=inicio, data_fim=fim, status_ativo='todos')))
            fontes['ocorrencias'] = ler('ocorrencias', lambda: servicos['ocorrencias'].listar(
                busca=busca if contrato_id is None else '', filtros=dict(contrato_id=contrato_id, status_ativo='todos')))
        return render_template('admin_contratos.html', fontes=fontes, contrato=contrato,
                               contrato_id=contrato_id, responsaveis=responsaveis, periodo=periodo, busca=busca)

    @bp.get('/', strict_slashes=False)
    @admin_required
    def painel():
        return consultar()

    @bp.get('/contratos')
    @admin_required
    def contratos_lista():
        return consultar()

    @bp.get('/contratos/<int:contrato_id>')
    @admin_required
    def contratos_detalhe(contrato_id):
        return consultar(contrato_id)

    from .execucao import registrar_consulta_execucao
    registrar_consulta_execucao(bp, conectar_banco, exigir_admin)
    return bp
