# RECIC3 F05.2 — Versão integrada local

27/12/2026 · America/Sao_Paulo. Consolidação local entregue, sem implantação. Avanço formal homologado preservado em **70%**; F05.3 não iniciada.

## Resultado

Worktree: `C:\Users\marco\recic3_maz_persistencia\.worktrees\f05_2`

Branch: `feat/recic3-integrada-f05-2`. Base de produção: `a08248c194e055e3904f795f48745a08bba50375`; incrementos F01–F04 selecionados de `fa88ed1bbc51579df61274e86289c21e55599a56`; pacote contratual completo selecionado de `176583f6553fff6de626c246327aaf4489d7b69d`.

Foram usados o relatório e os dois JSONs F05.1-C existentes, sem refazer a reconciliação. Checkout original permanece no F04, com arquivos rastreados e índice intactos. `origin` continua apontando ao bundle de restauração. Não houve merge de históricos, commit, push ou alteração da master.

O portal ADMIN integra sínteses por UVR/período, contratos, termos aditivos, fiscalizações, ocorrências, medições, documentos, atestes e painel consultivo MAZ. As consultas usam os serviços completos e IDs/FKs do modelo de origem, sem inventar vínculo entre UVR, associação e contratada. O acesso transversal ADMIN permite consultar todas as contratadas; permissões dos demais usuários permanecem as existentes.

## Alterações

| Área | Entrega |
|---|---|
| Produção master | Somente `app.py` alterado: cartão ADMIN na tela inicial e composição final dos módulos. Entre funções/classes preexistentes, somente `index` recebeu o cartão; autenticação, loader, controles e rotas legadas foram preservados. Demais arquivos master iguais, considerando a normalização CRLF do Git. |
| F01 | `modulos/admin_portal.py`, `templates/admin_portal.html` e `static/css/admin_integrado.css`: portal e navegação para módulos existentes, identidade verde RECIC3 e CSS separado. |
| F02/F03 | `modulos/admin_consultas_contratuais/`, `templates/admin_contratos.html` e `admin_execucao.html`: namespace próprio `admin_contratos`, conexão somente leitura e fachada limitada a `listar`/`obter`. Links, imports e gates realocados. |
| Fiscalização completa | Todos os **102 arquivos** da main incorporados seletivamente, sem perda de serviços, rotas, validadores ou migrations. **35 templates** adaptados para o token CSRF isolado; o layout também tem retorno ADMIN e aviso de escrita desabilitada. |
| Dependências contratuais | `logging_operacional.py` da main, sem ativar seu bootstrap global; `modulos/integracao_fiscalizacao.py` adiciona opt-in, reconferência ADMIN, CSRF de sessão e gate separado de escrita. Nenhuma dependência nova no requirements de produção. |
| F04 | `modulos/esg/painel_admin.py`, `REFERENCIAS_F04.json` e `templates/admin_maz.html`. Núcleo, catálogo, temas e identidade MAZ existentes preservados. |
| Validação e prévia | Quatro arquivos de testes ADMIN adaptados; `tests/f05_2_support.py`, `tests/test_f05_2_integracao.py` e `preview_f05_2.py`. |

A lista nominal de arquivos e suas origens está em `RECIC3_F05_2_ORIGENS.json`; a validação final e os hashes estão em `RECIC3_F05_2_VALIDACAO.json`. Candidatos de persistência, reviews e dados locais não homologados não foram incorporados. Os uploads já rastreados na master permanecem preservados, sem uso nos testes.

## Rotas e flags

| Superfície | Acesso | Flag nova, padrão `false` |
|---|---|---|
| Portal e cartão inicial | `/admin/portal/` | `ADMIN_PORTAL_ENABLED` |
| Contratos/instrumentos/fiscalizações | `/admin/portal/contratos/` | `ADMIN_CONTRATOS_ENABLED`, além do portal |
| Medições/documentos/atestes | `/admin/portal/contratos/execucao` | `ADMIN_EXECUCAO_ENABLED`, além das anteriores |
| Painel MAZ | `/admin/portal/esg-maz/` | `ADMIN_MAZ_ENABLED`, além do portal, flag MAZ nativa e identidade exigida |
| Gestão contratual completa | `/fiscalizacao-contratos` | `FISCALIZACAO_CONTRATOS_ENABLED` |
| Escrita da gestão completa | Mesmas rotas de gestão, métodos mutáveis | `FISCALIZACAO_CONTRATOS_WRITE_ENABLED`, além da gestão, ADMIN reconferido e CSRF válido |

O blueprint de gestão completa só é registrado quando habilitado; também reconfere a flag em cada requisição. As 13 rotas novas de consulta ADMIN são GET-only. O controle de sessão e `exigir_admin` vêm da master; não foi criado outro login. Os gates consultivos MAZ continuam negando identidade ausente/inativa. Pesagens operacionais, indicadores não homologados, cálculo/publicação oficial e candidatos bloqueados não foram ativados. RF-1A e 10.2C continuam NO-GO; A31.02 bloqueado; 18D.3 não reaberta.

## Testes e prévia

**59 testes aprovados:** 50 regressões ADMIN F01–F04 adaptadas aos serviços completos e nove testes da composição integrada. Cobrem vínculos explícitos e filtros, indisponibilidade distinta de zero, somente leitura, fechamento de conexões, sessão/login reais, perfis, revogação, acesso AUDITOR preservado, flags, CSRF e cadastro contratual com serviço de escrita mockado. Nenhuma suíte histórica de auditoria foi reexecutada.

**17 telas exportadas** em `.local/f05_2_preview/`: módulos, portal, consultas/detalhes contratuais e de execução, MAZ, gestão e os cinco destinos legados examinados. São as rotas/templates reais, com sessão e registros sintéticos. O harness usa uma cópia AST de `app.py`, suprimindo apenas dotenv, configuração Cloudinary, migração de importação e inicialização/sementes de banco; o arquivo de produção não foi modificado para acomodar a prévia. Conexões reais e integrações externas são bloqueadas.

A prévia HTTP foi conferida em `http://127.0.0.1:5055/`: módulos, portal, contratos, MAZ e CSS responderam 200; tentativa de servir upload retornou 404 e POST retornou 405. O servidor de prévia restringe a navegação ao recorte sintético, sem servir uploads de produção. Inspeção visual por navegador não foi possível porque o runtime de navegador estava indisponível; HTML/renderização e navegação foram verificados pelo cliente Flask e por HTTP local.

PowerShell, para a instalação isolada já preparada:

```powershell
Set-Location C:\Users\marco\recic3_maz_persistencia\.worktrees\f05_2
$env:PYTHONPATH = "$PWD\.local\deps"
$env:PYTHONIOENCODING = 'utf-8'
python -B -m unittest discover -s tests -p 'test_admin_*.py' -v
python -B -m unittest discover -s tests -p 'test_f05_2_integracao.py' -v
python -B preview_f05_2.py --export
python -B preview_f05_2.py
```

Abrir `http://127.0.0.1:5055/` → **ADMIN integrado**. Encerrar com `Ctrl+C` no terminal que iniciou o servidor. Se a porta já estiver ocupada pela prévia desta entrega, usar a instância existente. Para recriar as dependências, em ambiente isolado, usar `python -m pip install --target .local/deps -r requirements.txt`; não executar `app.py` ou `gunicorn app:app` como atalho de teste sem banco.

## Pendências reais para implantação

- **Schema contratual:** existência/compatibilidade das tabelas `fc_*`, FKs para usuários e onze migrations não conferidas no banco. Os SQLs foram preservados como arquivos; nenhum foi executado. Sem isso, as consultas podem informar fonte indisponível e a gestão não está liberada para uso real.
- **Vínculos institucionais:** o modelo reaproveitado usa `fc_empresas`, `fc_servidores` e seus vínculos contratuais existentes. Não há vínculo homologado com `associados`/UVRs; nenhum cadastro foi duplicado, sincronizado ou ligado por semelhança de nomes. Novos tipos de instrumentos/obrigações além dos suportados permanecem indisponíveis.
- **Runtime/configuração:** conferir Python e build/start efetivos do Render e compatibilidade com os pins master, mantidos. Para storage contratual, conferir os três nomes individuais Cloudinary e o prefixo de pasta por ambiente; apenas `CLOUDINARY_URL` do legado não garante esse contrato. Nenhum segredo foi consultado.
- **Inicialização legada:** master continua com migração em importação e hook de criação/ajuste de schema. Esse comportamento preexistente foi preservado e só é suprimido no harness. Antes de um futuro start/deploy, sua execução deve ser tratada explicitamente; esta entrega não autoriza SQL automático.
- **Habilitação:** flags permanecem desligadas por padrão. Escrita contratual exige decisão própria, schema/configuração compatíveis e validação da operação com armazenamento; o teste de criação desta missão usa mock. Configuração e dados reais, armazenamento e serviço Render não foram exercitados.

Não foram executados SQL real, migrations, push, merge na master, alterações no Render ou deploy. F05.3 permanece fora do escopo.
