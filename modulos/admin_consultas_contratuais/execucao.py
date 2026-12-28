"""F03: consultas de execução, sem promover atestes a pagamentos ou pesos."""
from datetime import date
from decimal import Decimal, InvalidOperation
from functools import wraps
import re

from flask import abort, current_app, render_template, request

from .consulta import consultar_execucao, ItemExecucaoNaoEncontrado
from modulos.fiscalizacao_contratos.permissions import admin_required


def registrar_consulta_execucao(bp, conectar, exigir_admin):
    endpoints = {'execucao', 'medicoes_lista', 'medicoes_detalhe', 'atestes_lista',
                 'atestes_detalhe', 'documentos_lista', 'documentos_detalhe'}

    @bp.before_request
    def verificar_execucao():
        if (request.endpoint in {'admin_contratos.' + item for item in endpoints}
                and current_app.config.get('ADMIN_EXECUCAO_ENABLED') is not True):
            abort(404)

    @bp.app_template_filter('fc_num_consulta')
    def numero(value):
        if value is None or isinstance(value, bool):
            return 'Indisponível'
        try:
            number = Decimal(str(value))
            return format(number, 'f') if number.is_finite() else 'Indisponível'
        except (ValueError, InvalidOperation):
            return 'Indisponível'

    def protegido(view):
        @admin_required
        @wraps(view)
        def wrapped(*args, **kwargs):
            try:
                bloqueio = exigir_admin()
            except Exception:
                current_app.logger.warning('F03: autorização administrativa indisponível.')
                abort(403)
            return bloqueio if bloqueio is not None else view(*args, **kwargs)
        return wrapped

    def filtros():
        periodo = request.args.get('periodo', date.today().strftime('%Y-%m'))
        if not re.fullmatch(r'[0-9]{4}-(0[1-9]|1[0-2])', periodo):
            abort(400, 'Período inválido; use AAAA-MM.')
        try:
            competencia = date.fromisoformat(periodo + '-01')
        except ValueError:
            abort(400, 'Período inválido.')
        raw = request.args.get('contrato_id', '')
        if raw and (not re.fullmatch(r'[1-9][0-9]{0,18}', raw) or int(raw) >= 2**63):
            abort(400, 'Identificador contratual inválido.')
        busca = request.args.get('busca', '').strip()
        if len(busca) > 200:
            abort(400, 'Busca limitada a 200 caracteres.')
        return dict(periodo=periodo, competencia=competencia,
                    contrato_id=int(raw) if raw else None, busca=busca)

    def ler(fonte, metodo, *args, **kwargs):
        try:
            return consultar_execucao(conectar, fonte, metodo, *args, **kwargs)
        except ItemExecucaoNaoEncontrado:
            abort(404)
        except Exception:
            current_app.logger.warning('F03: fonte %s indisponível.', fonte)
            return None

    def lista():
        context = filtros()
        filtro = dict(contrato_id=context['contrato_id'], competencia=context['competencia'],
                      status_ativo='todos', versoes='todas')
        fontes = {
            'medicoes': ler('medicoes', 'listar', busca=context['busca'], filtros=filtro),
            'atestes': ler('atestes', 'listar', busca=context['busca'], filtros=filtro),
            'documentos': ler('documentos', 'listar', busca=context['busca'],
                              contrato_id=context['contrato_id'], status_ativo='todos'),
        }
        return render_template('admin_execucao.html', **context, fontes=fontes, tipo=None, detalhe=None)

    def detalhes(tipo, identificador):
        if not 0 < identificador < 2**63:
            abort(404)
        context = filtros()
        resultado = ler(tipo, 'obter', identificador)
        context.update(tipo=tipo, detalhe=None, fontes={})
        if resultado is not None:
            if tipo == 'medicoes':
                medicao, itens, ajustes, documentos, eventos, versoes = resultado
                # O identificador da medição, e não coincidência de mês/valor, define o vínculo.
                atestes = ler('atestes', 'listar', filtros=dict(
                    contrato_id=medicao['contrato_id'], competencia=medicao['competencia'], status_ativo='todos'))
                relacionados = None if atestes is None else [a for a in atestes if a.get('medicao_id') == medicao['id']]
                context.update(detalhe=medicao, itens=itens, ajustes=ajustes, documentos=documentos,
                               eventos=eventos, versoes=versoes, atestes=relacionados)
            elif tipo == 'atestes':
                ateste, notas, documentos, eventos, total, diferenca = resultado
                context.update(detalhe=ateste, notas=notas, documentos=documentos,
                               eventos=eventos, total_notas=total, diferenca_notas=diferenca)
            else:
                context['detalhe'] = resultado
        return render_template('admin_execucao.html', **context)

    for rule, endpoint in (('/execucao', 'execucao'), ('/medicoes', 'medicoes_lista'),
                           ('/atestes', 'atestes_lista'), ('/documentos', 'documentos_lista')):
        bp.add_url_rule(rule, endpoint, protegido(lista), methods=['GET'])

    @bp.get('/medicoes/<int:medicao_id>')
    @protegido
    def medicoes_detalhe(medicao_id):
        return detalhes('medicoes', medicao_id)

    @bp.get('/atestes/<int:ateste_id>')
    @protegido
    def atestes_detalhe(ateste_id):
        return detalhes('atestes', ateste_id)

    @bp.get('/documentos/<int:documento_id>')
    @protegido
    def documentos_detalhe(documento_id):
        return detalhes('documentos', documento_id)
