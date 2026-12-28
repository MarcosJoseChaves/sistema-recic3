"""Portal ADMIN integrado, somente leitura e sem inicialização de banco."""
import re
from datetime import date

from flask import Blueprint, abort, current_app, render_template, request, url_for
from flask_login import current_user, login_required


def habilitado(value):
    return str(value or '').strip().lower() in {'1', 'true', 'yes', 'on'}


def pode_ver_cartao():
    return (current_user.is_authenticated
            and current_user.role == 'admin'
            and not str(getattr(current_user, 'username', '')).strip().lower().startswith('uvr'))


def adicionar_cartao_admin(app, modulos):
    if app.config.get('ADMIN_PORTAL_ENABLED') is True and pode_ver_cartao():
        modulos.append(dict(nome='ADMIN integrado', descricao='Síntese por UVR e período, com acesso aos módulos existentes.',
                            icone='fa-gauge-high', rota='admin_portal.inicio', cor='success',
                            disponivel=True, badge='ADMIN'))


def consultar(conectar, sql, params=()):
    """Uma transação somente leitura por fonte; falhas não contaminam outras fontes."""
    conn = cur = None
    try:
        conn = conectar()
        conn.set_session(readonly=True)
        cur = conn.cursor()
        cur.execute(sql, params)
        return cur.fetchall()
    finally:
        if cur is not None:
            cur.close()
        if conn is not None:
            try:
                conn.rollback()
            finally:
                conn.close()


def configurar_portal_admin(app, conectar, exigir_admin):
    app.config.setdefault('ADMIN_PORTAL_ENABLED', False)
    bp = Blueprint('admin_portal', __name__)

    @bp.app_context_processor
    def destinos_disponiveis():
        return dict(current_app_endpoints=tuple(app.view_functions))

    @bp.before_request
    def verificar_flag():
        if current_app.config.get('ADMIN_PORTAL_ENABLED') is not True:
            abort(404)

    @bp.after_request
    def nao_armazenar(response):
        response.headers['Cache-Control'] = 'no-store'
        return response

    @bp.get('/')
    @login_required
    def inicio():
        try:
            bloqueio = exigir_admin()
        except Exception:
            current_app.logger.warning('Portal ADMIN: validação administrativa indisponível.')
            abort(403)
        if bloqueio is not None:
            return bloqueio
        periodo = request.args.get('periodo', date.today().strftime('%Y-%m'))
        if not re.fullmatch(r'[0-9]{4}-(0[1-9]|1[0-2])', periodo):
            abort(400, 'Período inválido; use AAAA-MM.')
        try:
            inicio_mes = date.fromisoformat(periodo + '-01')
            proximo_mes = (date(inicio_mes.year + 1, 1, 1) if inicio_mes.month == 12
                           else date(inicio_mes.year, inicio_mes.month + 1, 1))
        except ValueError:
            abort(400, 'Período fora do intervalo suportado.')

        def ler(fonte, sql, params=()):
            try:
                return consultar(conectar, sql, params)
            except Exception:
                current_app.logger.warning('Portal ADMIN: fonte %s indisponível.', fonte)
                return None

        uvrs, fontes_indisponiveis = set(), []
        # Identificadores textuais usados pelo legado, sem fallback fictício.
        for tabela, coluna in (('cadastros', 'uvr'), ('usuarios', 'uvr_acesso'),
                               ('associados', 'uvr'), ('documentos', 'uvr'),
                               ('transacoes_financeiras', 'uvr')):
            rows = ler(tabela, f'SELECT DISTINCT {coluna} FROM {tabela} WHERE {coluna} IS NOT NULL AND {coluna} <> %s', ('',))
            if rows is None:
                fontes_indisponiveis.append(tabela)
            else:
                uvrs.update(row[0] for row in rows)
        uvr = request.args.get('uvr', '')
        if uvr and uvr not in uvrs:
            abort(400, 'UVR não encontrada nas fontes disponíveis.')
        filtro = ' WHERE uvr = %s' if uvr else ' WHERE 1=1'
        params = (uvr,) if uvr else ()
        cards = []
        fontes = (
            ('Associados', 'associados', 'status', '', (), 'Cadastro atual; não representa posição histórica.',
             'coleta_seletiva', {}, 'Cadastros → Gerenciar Associados (aplique o filtro na tela).'),
            ('Documentos', 'documentos', 'status',
             ' AND COALESCE(competencia, data_envio::date) >= %s AND COALESCE(competencia, data_envio::date) < %s',
             (inicio_mes, proximo_mes), 'Competência; na ausência, data de envio.',
             'documentos', dict(filtro_uvr=uvr, mes_inicio=periodo, mes_fim=periodo), 'Abrir documentos filtrados'),
            ('Financeiro', 'transacoes_financeiras', 'status_pagamento',
             ' AND data_documento >= %s AND data_documento < %s', (inicio_mes, proximo_mes),
             'Quantidade de transações por situação de pagamento e data do documento; não é saldo de caixa.',
             'coleta_seletiva', {}, 'Financeiro → Pesquisar Transações (aplique os filtros na tela).'),
            ('Auditoria', 'auditoria_relatorios', 'periodo_analise', ' AND periodo_analise = %s', (periodo,),
             'Relatórios já gerados no período. Nenhuma auditoria é executada.',
             'auditoria', dict(uvr=uvr, periodo_analise=periodo), 'Abrir auditoria no período'),
        )
        for titulo, tabela, grupo, recorte, datas, nota, endpoint, args, link_texto in fontes:
            rows = ler(tabela, f'SELECT {grupo}, COUNT(*) FROM {tabela}' + filtro + recorte + f' GROUP BY {grupo}', params + datas)
            cards.append(dict(titulo=titulo, rows=rows, total=sum(r[1] for r in rows) if rows is not None else None,
                              nota=nota, link=url_for(endpoint, **args) if endpoint in app.view_functions else None,
                              link_texto=link_texto))
        return render_template('admin_portal.html', uvrs=sorted(uvrs), uvr=uvr, periodo=periodo,
                               cards=cards, fontes_indisponiveis=fontes_indisponiveis)

    app.register_blueprint(bp, url_prefix='/admin/portal')
