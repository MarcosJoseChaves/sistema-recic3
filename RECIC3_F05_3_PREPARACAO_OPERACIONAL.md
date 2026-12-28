# RECIC3 F05.3 — Preparação operacional

28/12/2026 · America/Sao_Paulo. **F05.2 homologada com ressalvas; avanço formal: 76%.** Sem implantação. F05.4 não iniciada.

## Entrega

Trabalho restrito ao worktree `.worktrees/f05_2`, branch `feat/recic3-integrada-f05-2`. Checkpoint F05.2: **`c6af90aa40e8ebbd6d5223fd9e022955133b0f82`**, 128 arquivos por allowlist, incluindo o registro de homologação. Os 126 hashes da entrega anterior foram conferidos sem divergência antes desse commit. O checkpoint operacional F05.3 é o commit subsequente desta branch; consultar `git log -2 --oneline`.

Preservados F01–F04, os **102 arquivos contratuais**, autenticação, permissões e módulos de produção. A F05.3 modifica somente `app.py` na aplicação: remove a migração em importação, o registro do hook inicializador e a semeadura da Ouvidoria por GET; desativa `/setup_banco` com HTTP 410; adiciona `/health` sem banco; remove o log de prefixos/erros contendo credenciais Cloudinary. Os helpers legados permanecem para manutenção explícita fora do HTTP. Não há flag que religue SQL automático no deploy.

## Migrations e fluxos

Os onze SQLs originais foram mantidos. `operacao/migracoes_contratuais.py` inventaria hashes, tabelas, FKs e dependências, fecha o subconjunto selecionado e ordena a aplicação. A dependência externa é `usuarios(id)` inteiro com chave referenciável. O inventário detalhado está em `RECIC3_F05_3_POSTGRES.json`.

O runner cria **seu próprio cluster PostgreSQL 17 local**, diretório `.local/f05_3_pg_<token>`, banco/porta aleatórios e somente `127.0.0.1`. Não recebe DSN nem usa `DATABASE_URL` externa. Aplicação/reversão exigem marca exclusiva no banco. O runner controla a transação externa sem alterar os BEGIN/COMMIT dos arquivos de origem; não presume compatibilidade de tabelas preexistentes. A reversão usa ordem inversa e `RESTRICT`, sem `CASCADE`, apenas no descarte.

**Oito verificações PostgreSQL aprovadas:** seleção 003 fecha 001–003 e reverte; onze migrations em lote com rollback atômico; aplicação integral ordenada; referência inexistente negada; criação/atualização/leitura de contrato e vínculos, aditivo, fiscalização, documento, medição com item e aprovação, e ateste; escrita HTTP real com flag/CSRF; login/sessão/perfis/revogação com PostgreSQL; reversão total preservando quatro usuários sintéticos. O cluster foi parado. Conteúdo/storage documental são sintéticos, sem acesso ao Cloudinary.

**Cinco regressões operacionais aprovadas:** importação real/primeira requisição/health sem SQL, log sem credenciais mesmo sob erro, Ouvidoria sem seed por GET, gestão independente das consultas e painel MAZ independente do schema contratual. Os 59 testes F05.2 são evidência reaproveitada, não reexecutada como auditoria.

## Implantação e retorno preparados

- Matriz objetiva de Render/Cloudinary e flags: `operacao/RENDER_CLOUDINARY.md`.
- Backup, liberação gradual, pós-deploy e retorno: `operacao/IMPLANTACAO_E_RETORNO.md`.
- Patch de retorno sobre a master anterior: `operacao/rollback_master_sem_autosql.patch`, conferido com `git apply --check` contra uma cópia local do SHA `a08248c...`. Nenhuma branch anterior foi alterada. O patch ainda exige smoke test/build próprios antes de um retorno autorizado.

Primeira contenção/retorno: desligar as seis flags novas, preservando a correção de inicialização e os dados. Um rollback direto para o artefato antigo reintroduz migração automática; por isso a variante sem autosql está preparada. Não usar a reversão destrutiva do ensaio em produção, nem apagar tabelas ou uploads após escritas reais. Backup e restauração devem ser comprovados em destino isolado, antes de intervenção estrutural.

Podem ser liberados **sem schema `fc_*`**, com legado compatível e configuração atual preservada: Coleta Seletiva, Ouvidoria, Auditoria, Entrega/Documentos; portal ADMIN F01; MAZ nativo e painel F04 com seus gates. Contratos F02, execução F03 e gestão/escrita completa dependem do schema contratual. Cada grupo tem ativação própria; escrita exige flag adicional e CSRF. Todas as novas flags continuam desligadas por padrão. Pesagens operacionais, indicadores não homologados e publicação oficial continuam bloqueados; RF-1A/10.2C NO-GO, A31.02 bloqueado e 18D.3 não reaberta.

## PowerShell — somente validação local

```powershell
Set-Location C:\Users\marco\recic3_maz_persistencia\.worktrees\f05_2
$env:PYTHONPATH = "$PWD\.local\deps"
$env:PYTHONIOENCODING = 'utf-8'
python -B -m unittest discover -s tests -p 'test_f05_3_startup.py' -v
python -B -m operacao.validar_postgres_descartavel --pg-bin 'C:\Program Files\PostgreSQL\17\bin'
git log -2 --oneline
```

Os comandos SQL do runner só atingem o cluster que ele próprio cria. Seus dados/logs permanecem em `.local`, fora do checkpoint. A prévia sintética anterior pode ser iniciada com `python -B preview_f05_2.py`; não iniciar o app real como atalho de teste com credenciais de produção.

## Somente pendências impeditivas

1. **Grupos contratuais:** preflight autorizado do schema real, `usuarios.id`/FKs/índices e eventual aplicação seletiva revisada, após backup/restauração comprovados. A reversibilidade do banco vazio descartável não certifica estruturas ou dados existentes em produção. Não bloqueia os grupos independentes acima.
2. **Storage contratual real:** conferir os nomes individuais Cloudinary e prefixo de pasta por ambiente na infraestrutura atual; validar arquivo descartável/ACL em etapa autorizada. O ensaio sintético não certifica credenciais, conta, acervo ou upload externo.
3. **Qualquer liberação online:** conferir o SHA aprovado e configuração efetiva do serviço Render, Python/build/start/PORT, secrets atuais, janela e política de auto-deploy; disponibilizar o checkpoint remoto somente após autorização própria. Não foram lidos valores reais nem operado o Dashboard.

Não houve acesso ao banco de produção, push, merge na master, alteração no Render ou deploy. Evidências finais: `RECIC3_F05_3_EVIDENCIAS.json` e `RECIC3_F05_3_POSTGRES.json`.
