# Procedimento mínimo — somente preparado

Nenhum passo externo foi executado. Exige autorização específica de publicação/produção; F05.4 não é iniciada por este documento.

1. **Fixar a entrega e a janela:** registrar o SHA aprovado, SHA implantado anterior, configuração efetiva sem valores secretos e responsáveis. Conservar o código com inicialização segura. Conferir branch e política de auto-deploy antes de qualquer push futuro.
2. **Backup:** obter backup/snapshot consistente do banco atual e inventário/versões do acervo Cloudinary, em destino restrito fora do Git. Conferir retenção e testar restauração em banco isolado antes de mudanças estruturais. Preservar também uploads locais ainda existentes; não apagar ou migrar acervo nesta etapa.
3. **Schema:** a reversão validada nesta missão vale para o cluster vazio e sintético criado pelo runner. `IF NOT EXISTS` não comprova equivalência de estruturas existentes. Produção exige preflight autorizado de `usuarios.id INTEGER`/chave e tabelas/colunas/FKs/índices contratuais. Preparar somente o subconjunto faltante com dependências fechadas. Não executar os onze arquivos cegamente sobre schema parcialmente existente.
4. **Primeira liberação:** flags contratuais e escrita `false`, mantendo o valor atual do MAZ nativo. Coleta, Ouvidoria, Auditoria, Entrega e Documentos existentes continuam como baseline. Portal ADMIN e painel consultivo podem ser habilitados separadamente, após validar sessão, fontes legadas e gates MAZ.
5. **Deploy futuro:** somente após aceite, disponibilizar o commit aprovado e usar os comandos de build/start conferidos na matriz. Não executar migrations/seed no build, pre-deploy, import ou health check. Uma intervenção de schema será operação separada, com backup e revisão próprios.
6. **Validação pós-deploy:** `/health` 200; login ADMIN e sessão; perfil UVR/visitante negado nas novas superfícies; AUDITOR preservado na auditoria legada; módulos preexistentes acessíveis conforme perfil; flags desligadas sem novos cartões/rotas ativas; logs sem credenciais ou DDL inesperado. Validar indisponibilidade de fontes distintamente de zero. Apenas após schema/storage aprovados, habilitar consultas e depois gestão/escrita em janela própria.
7. **Retorno rápido:** desligar as seis flags novas e reinicializar controladamente, preservando o código sem inicializadores automáticos. Isso mantém o baseline funcional da master sem remover dados contratuais. Não apagar uploads, tabelas ou registros durante a contenção.
8. **Retorno de código:** um rollback direto ao artefato master `a08248c...` reintroduz os inicializadores legados de banco. Não tratá-lo como retorno sem efeitos. Usar a variante dessa master com `operacao/rollback_master_sem_autosql.patch`, preparada nesta missão, em checkout/build separados e com smoke tests antes da publicação autorizada. Se o operador escolher o artefato antigo sem a correção, precisará avaliar explicitamente seus efeitos de banco.
9. **Dados após escritas:** retorno de código não reverte banco ou Cloudinary. Conservar `fc_*` aditivas; nunca aplicar o DROP do ensaio em produção. Restauração de backup pode perder escritas posteriores e exige decisão coordenada. Após retorno, repetir health/login/perfis e conferir integridade dos módulos existentes.

Exemplo de backup **não executado**, usando serviço libpq provisionado pelo operador para evitar credenciais na linha de comando:

```powershell
# Somente em janela autorizada e com pg_service.conf/secrets gerenciados pelo operador.
pg_dump --dbname="service=recic3_operador" --format=custom --file="C:\BackupsRestritos\recic3_pre_implantacao.dump"
# Restaurar e validar em destino isolado, nunca apontando pg_restore ao banco atual por engano.
```

O Render utiliza o artefato de build e configurações selecionadas do deploy de destino no rollback; comandos pre-deploy antigos podem voltar a executar. Conferir essa configuração também no retorno. [Documentação oficial](https://render.com/docs/rollbacks).
