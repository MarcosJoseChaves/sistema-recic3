"""Cria seu próprio PostgreSQL local, valida e para. Não aceita DSN ou produção.

Uso: python -B -m operacao.validar_postgres_descartavel --pg-bin <diretório>
SQL só ocorre no cluster novo .local/f05_3_pg_<token>, em 127.0.0.1 e porta aleatória.
"""
import argparse
from contextlib import ExitStack
from datetime import date, time
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import uuid
from unittest.mock import patch

from .migracoes_contratuais import ROOT, inventario, selecionar, aplicar, reverter


def run(pg_bin):
    token = uuid.uuid4().hex
    base = ROOT / '.local' / ('f05_3_pg_' + token)
    base.mkdir(parents=True)
    data = base / 'data'
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        port = s.getsockname()[1]
    dbname = 'recic3_f05_3_' + token
    owner = 'recic3_f05_owner'
    env = {k:os.environ[k] for k in ('SystemRoot','WINDIR','PATH','TEMP','TMP','COMSPEC','USERPROFILE','LOCALAPPDATA') if k in os.environ}
    env['PGCONNECT_TIMEOUT'] = '5'
    def command(exe, *args):
        # O daemon Windows pode herdar handles: arquivo local evita manter PIPE aberto.
        log = base / (exe + '.command.log')
        with log.open('ab') as stream:
            result = subprocess.run([str(pg_bin / exe), *map(str,args)], env=env,
                                    stdin=subprocess.DEVNULL, stdout=stream, stderr=subprocess.STDOUT,
                                    creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0), timeout=60)
        if result.returncode:
            raise RuntimeError(exe + ' falhou; consulte o log local descartável.')
    started = False
    result = {'missao':'F05.3', 'data_cliente':'2026-12-28', 'avanco_formal':76,
              'cluster':str(base.relative_to(ROOT)), 'host':'127.0.0.1', 'porta':port,
              'banco':dbname, 'dados':'exclusivamente sintéticos', 'checks':{}, 'migrations':inventario()}
    try:
        command('initdb.exe', '-D', data, '-U', owner, '-A', 'trust', '--no-locale', '-E', 'UTF8')
        command('pg_ctl.exe', '-D', data, '-l', base/'postgres.log', '-o', f'-h 127.0.0.1 -p {port} -c max_connections=20', '-w', 'start')
        started = True
        import psycopg2
        from psycopg2.extensions import parse_dsn
        real_connect = psycopg2.connect
        options = dict(host='127.0.0.1', port=port, user=owner, dbname=dbname, connect_timeout=5)
        def connect(*args, **kwargs):
            requested = parse_dsn(args[0]) if args else kwargs or options
            if any(str(requested.get(k)) != str(options[k]) for k in ('host','port','user','dbname')):
                raise AssertionError('Destino diferente do cluster criado pela missão.')
            if set(requested) - set(options):
                raise AssertionError('Opções de conexão não autorizadas.')
            return real_connect(**options)
        admin = real_connect(host='127.0.0.1', port=port, user=owner, dbname='postgres', connect_timeout=5)
        admin.autocommit = True
        from psycopg2 import sql
        with admin.cursor() as c:
            c.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(dbname)))
        admin.close()
        def tables(conn):
            with conn.cursor() as c:
                c.execute("SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename LIKE 'fc_%' ORDER BY 1")
                return [r[0] for r in c.fetchall()]
        conn = connect()
        with conn.cursor() as c:
            c.execute('CREATE TABLE f05_3_sandbox_marker(token TEXT PRIMARY KEY)')
            c.execute('INSERT INTO f05_3_sandbox_marker VALUES (%s)', (token,))
            c.execute('CREATE TABLE usuarios(id INTEGER PRIMARY KEY, username TEXT, password_hash TEXT, role TEXT, uvr_acesso TEXT, ativo BOOLEAN, inativado_em TIMESTAMPTZ)')
        conn.commit()
        partial = selecionar([3])
        assert [r['numero'] for r in partial] == [1,2,3]
        aplicar(conn, partial, token)
        assert len(tables(conn)) == 4
        reverter(conn, partial, token)
        assert not tables(conn)
        result['checks']['selecao_003_fecha_001_002_e_reverte'] = True
        full = selecionar()
        aplicar(conn, full, token, confirmar=False)
        assert not tables(conn)
        result['checks']['ddl_lote_11_rollback_atomico'] = True
        aplicar(conn, full, token)
        assert len(tables(conn)) == sum(len(r['tabelas']) for r in full)
        result['checks']['onze_migrations_aplicadas_em_ordem'] = True
        from werkzeug.security import generate_password_hash
        with conn.cursor() as c:
            for i,role in enumerate(['admin','uvr','auditor','visitante'],1):
                c.execute('INSERT INTO usuarios VALUES(%s,%s,%s,%s,%s,TRUE,NULL)',
                          (i,'gestor' if i==1 else role,generate_password_hash('f05-sintetico'),'admin' if i==1 else role,'UVR-SINTETICA'))
        conn.commit()
        # Toda conexão de serviços/app fica restrita aos parâmetros desse cluster.
        with ExitStack() as stack:
            stack.enter_context(patch.object(psycopg2, 'connect', connect))
            import requests, cloudinary.uploader
            def no_external(*args, **kwargs): raise AssertionError('Serviço externo proibido')
            stack.enter_context(patch.object(requests.sessions.Session, 'request', no_external))
            stack.enter_context(patch.object(cloudinary.uploader, 'upload', no_external))
            stack.enter_context(patch.object(cloudinary.uploader, 'destroy', no_external))
            from modulos.fiscalizacao_contratos.services.empresas_service import EmpresaService
            from modulos.fiscalizacao_contratos.services.servidores_service import ServidorService
            from modulos.fiscalizacao_contratos.services.contratos_service import ContratoService, ReferenciaContratoInvalidaError
            from modulos.fiscalizacao_contratos.services.aditivos_service import AditivoService
            from modulos.fiscalizacao_contratos.services.fiscalizacoes_service import FiscalizacaoService
            from modulos.fiscalizacao_contratos.services.documentos_service import DocumentoService
            from modulos.fiscalizacao_contratos.services.medicoes_service import MedicaoService
            from modulos.fiscalizacao_contratos.services.atestes_service import AtesteService
            company = EmpresaService(connect).criar(dict(cnpj='11222333000181',razao_social='Associação sintética',nome_fantasia=None,
                cep='85960000',logradouro=None,numero=None,bairro=None,cidade='Marechal',uf='PR',telefone=None,email=None),1)
            server = ServidorService(connect).criar(dict(nome='Fiscal sintético',matricula='F05-001',cargo=None,
                setor=None,telefone=None,email=None,observacoes=None),1)
            contracts = ContratoService(connect)
            contract_data = dict(numero_contrato='F05-CT-001',processo_administrativo='F05-SINTETICO',objeto='Serviço sintético',empresa_id=company,
                valor_original=Decimal('1000'),data_assinatura=date(2026,1,1),vigencia_inicio=date(2026,1,1),vigencia_fim=date(2027,12,31),situacao='Vigente',observacoes=None)
            responsible = dict(gestor_id=server,fiscal_titular_id=server,fiscais_substitutos=[])
            contract = contracts.criar(contract_data,responsible,1)
            assert contracts.obter(contract)[0]['empresa_id'] == company
            contracts.atualizar(contract,{**contract_data,'objeto':'Serviço sintético atualizado'},responsible,1)
            try:
                contracts.criar({**contract_data,'numero_contrato':'INVALIDO','empresa_id':999999},responsible,1)
            except ReferenciaContratoInvalidaError:
                result['checks']['referencia_inexistente_negada_sem_gravar'] = True
            else: raise AssertionError('Referência inválida aceita')
            addendum = AditivoService(connect).criar(dict(contrato_id=contract,numero_termo='TA-001',tipo_aditivo='Prazo',
                data_assinatura=date(2026,12,1),data_inicio_efeitos=date(2027,1,1),dias_acrescidos=30,nova_vigencia_fim=date(2028,1,30),
                valor_acrescimo=Decimal('0'),valor_supressao=Decimal('0'),percentual_alteracao=None,descricao_alteracao='Prazo sintético',justificativa='Teste',observacoes=None),1)
            inspection = FiscalizacaoService(connect).criar(dict(contrato_id=contract,servidor_responsavel_id=server,data_fiscalizacao=date(2026,12,1),
                hora_inicio=time(9),hora_fim=time(10),tipo_fiscalizacao='Rotina',local_fiscalizacao='Local sintético',objeto_verificado='Serviço',resultado='Conforme',observacoes=None),1)
            class SyntheticStorage:
                def enviar(self,arquivo,contrato_id,aditivo_id=None):
                    return dict(armazenamento_provedor='cloudinary',armazenamento_chave='sintetico/f05/documento',armazenamento_versao='1')
                def remover(self,chave): pass
            content = b'F05 DOCUMENTO EXCLUSIVAMENTE SINTETICO'
            document = DocumentoService(connect).criar(dict(contrato_id=contract,aditivo_id=addendum,categoria='Relatório',titulo='Evidência sintética',descricao=None),
                dict(nome_original='sintetico.pdf',conteudo=content,mime_type='application/pdf',extensao='pdf',tamanho_bytes=len(content),sha256=hashlib.sha256(content).hexdigest()),1,SyntheticStorage())
            measures = MedicaoService(connect)
            measure = measures.criar(dict(contrato_id=contract,numero_medicao=1,competencia=date(2026,12,1),periodo_inicio=date(2026,12,1),
                periodo_fim=date(2026,12,31),servidor_fiscal_id=server,data_apresentacao=date(2026,12,28),observacoes=None),1)
            measures.criar_item(measure,dict(planilha_item_id=None,codigo_item='S-1',descricao='Serviço sintético',unidade='un',quantidade_prevista=Decimal('2'),
                quantidade_medida=Decimal('1'),preco_unitario=Decimal('100'),justificativa_excedente=None,observacoes=None,ordem=1),1)
            measures.vincular_documento(measure,document,'Evidência da execução',None,1)
            measures.enviar_analise(measure,1)
            measures.aprovar(measure,server,1)
            attestations = AtesteService(connect)
            attestation = attestations.criar(dict(medicao_id=measure,numero_ateste=1,servidor_atestador_id=server,parecer='Execução sintética verificada',observacoes=None),1)
            from modulos.fiscalizacao_contratos.validacoes_atestes import CATEGORIAS_DOCUMENTO_ATESTE
            attestations.vincular_documento(attestation,document,CATEGORIAS_DOCUMENTO_ATESTE[0],None,1)
            attestations.atestar(attestation,1)
            assert attestations.obter(attestation)[0]['status']=='Atestado'
            result['checks']['crud_contrato_instrumento_fiscalizacao_documento_medicao_ateste'] = True
            result['ids_sinteticos'] = dict(empresa=company,servidor=server,contrato=contract,aditivo=addendum,fiscalizacao=inspection,documento=document,medicao=measure,ateste=attestation)
            # HTTP real sobre o mesmo banco descartável: login, sessão e autorização.
            sys.path.insert(0,str(ROOT/'tests'))
            from test_f05_3_startup import importar_app
            from psycopg2.extensions import make_dsn
            app_module = importar_app({'DATABASE_URL':make_dsn(**options),'ESG_MAZ_NATIVE_ENABLED':'true','ADMIN_PORTAL_ENABLED':'true',
                'ADMIN_CONTRATOS_ENABLED':'true','ADMIN_EXECUCAO_ENABLED':'true','ADMIN_MAZ_ENABLED':'true','FISCALIZACAO_CONTRATOS_ENABLED':'true'})
            client = app_module.app.test_client()
            assert client.post('/login',data={'username':'gestor','password':'f05-sintetico'}).status_code==302
            assert client.get('/admin/portal/contratos/contratos/'+str(contract)+'?periodo=2026-12').status_code==200
            assert client.get('/admin/portal/contratos/medicoes/'+str(measure)+'?periodo=2026-12').status_code==200
            assert client.get('/admin/portal/contratos/atestes/'+str(attestation)+'?periodo=2026-12').status_code==200
            assert client.get('/admin/portal/esg-maz/').status_code==200
            assert client.post('/fiscalizacao-contratos/empresas/nova').status_code==404
            app_module.app.config['FISCALIZACAO_CONTRATOS_WRITE_ENABLED'] = True
            assert client.post('/fiscalizacao-contratos/empresas/nova').status_code==400
            form = client.get('/fiscalizacao-contratos/empresas/nova').get_data(as_text=True)
            csrf = re.search(r'name="csrf_token" value="([a-f0-9]{64})"',form).group(1)
            response = client.post('/fiscalizacao-contratos/empresas/nova', data=dict(
                csrf_token=csrf, cnpj='04252011000110', razao_social='Empresa HTTP sintética', cep='85960000'))
            assert response.status_code==302
            assert len(EmpresaService(connect).listar())==2
            result['checks']['escrita_http_real_com_flag_csrf_e_postgres_descartavel'] = True
            for identity in (2,3,4):
                with client.session_transaction() as session: session['_user_id']=str(identity)
                assert client.get('/admin/portal/contratos/').status_code==403
                assert client.get('/fiscalizacao-contratos').status_code==403
            with client.session_transaction() as session: session['_user_id']='1'
            with conn.cursor() as c:c.execute("UPDATE usuarios SET role='auditor' WHERE id=1")
            conn.commit()
            assert client.get('/admin/portal/contratos/').status_code==403
            result['checks']['login_admin_sessao_perfis_revogacao_http_postgres'] = True
        reverter(conn,full,token)
        assert not tables(conn)
        with conn.cursor() as c:
            c.execute('SELECT count(*) FROM usuarios')
            assert c.fetchone()[0]==4
        result['checks']['reversao_total_sem_cascade_preserva_usuarios'] = True
        conn.close()
        result['todos_aprovados'] = all(result['checks'].values())
    finally:
        if started or (data / 'postmaster.pid').exists():
            command('pg_ctl.exe','-D',data,'-m','fast','-w','stop')
            result['cluster_parado'] = True
        (ROOT/'RECIC3_F05_3_POSTGRES.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n',encoding='utf8')
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--pg-bin',type=Path,default=Path(r'C:\Program Files\PostgreSQL\17\bin'))
    args = parser.parse_args()
    evidence = run(args.pg_bin.resolve())
    print(json.dumps({'checks':evidence['checks'],'todos_aprovados':evidence['todos_aprovados'],'cluster_parado':evidence['cluster_parado']},ensure_ascii=False))
