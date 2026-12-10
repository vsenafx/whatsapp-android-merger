🌐 **Idioma:** [English](README.md) | **Português (Brasil)**

# WhatsApp Android Merger

Mescle dois bancos de dados descriptografados `msgstore.db` do WhatsApp Android (`.crypt15`) em um único banco em ordem cronológica global, com busca completa (FTS4), mapeamento de caminhos de mídia e unificação de contatos `@lid` ↔ `@s.whatsapp.net` — **sem precisar de root**.

---

## Por que este projeto existe

Este projeto nasceu de uma necessidade real: **aposentar um chip/número antigo sem perder anos de histórico de conversas** ao migrar para outra conta ou número.

Quem usa duas contas lado a lado no mesmo aparelho (como WhatsApp Normal + WhatsApp Business, Samsung Dual Messenger, Pasta Segura ou Dual Space) e quer consolidar tudo em um único aplicativo não encontra uma opção oficial de "mesclar históricos" no WhatsApp — e depender de ferramentas pagas duvidosas ou de root traz riscos desnecessários.

Felizmente, o próprio WhatsApp Android permite ativar o **backup criptografado de ponta a ponta com chave de 64 dígitos**. Usando a ferramenta open-source `wa-crypt-tools` para descriptografar e re-criptografar os arquivos junto com este script, você realiza toda a unificação offline no seu PC com controle total.

---

## Cenários Suportados

| Origem (`--source`) | Destino (`--target`) | Caso de Uso Típico | `--media-mode` | Status |
| :--- | :--- | :--- | :--- | :--- |
| **WhatsApp Normal** | **WhatsApp Business** | Migrar histórico pessoal para o Business | `auto` → `to-business` | **Testado em produção (+500k mensagens)** |
| **WhatsApp Business** | **WhatsApp Normal** | Trazer histórico do Business de volta para o Normal | `auto` → `to-normal` | Suportado |
| **WhatsApp Normal** | **WhatsApp Normal** | Unificar Samsung Dual Messenger, Pasta Segura, Dual Space ou aposentar chip antigo | `auto` → `none` | Suportado |
| **WhatsApp Business** | **WhatsApp Business** | Unificar apps clonados ou duas contas Business | `auto` → `none` | Suportado |

---

## Como funciona por baixo dos panos

1. **Resolução de identidades (`@lid` ↔ `@s.whatsapp.net`):**
   Versões atuais do WhatsApp identificam contatos tanto pelo JID com telefone (`<telefone>@s.whatsapp.net`) quanto por Linked ID (`<id>@lid`). O script cruza as tabelas `jid_map` e `chat.account_jid_row_id` dos dois bancos para unificar as conversas do mesmo contato em um único chat, evitando duplicações.
2. **União de colunas por nome:**
   Em vez de exigir esquemas idênticos, as tabelas são copiadas fazendo interseção de colunas por nome (`common_cols`), absorvendo diferenças entre WhatsApp Normal, Business e versões próximas do app.
3. **Deduplicação e tag opcional para dias sobrepostos:**
   Mensagens já existentes no destino (identificadas por `(chat_row_id, from_me, key_id)`) são ignoradas. Se `--overlap-tag` for informado (ex.: `"[OLD] "`), mensagens e legendas de mídia importadas em dias locais em que o destino também teve conversa no mesmo chat recebem o prefixo para facilitar a identificação.
4. **Ordenação cronológica global (`sort_id`) e ponteiros do chat:**
   O WhatsApp ordena mensagens na tela pelo campo `sort_id`, e não apenas pelo `timestamp`. Após importar mensagens e mais de 60 tabelas satélites (mídias, respostas citadas, reações, enquetes, vCards, chamadas, recibos, threads, grupos, canais), o script recalcula o `sort_id` globalmente por `(timestamp, _id)` e atualiza os ponteiros de última mensagem e leitura de cada chat.
5. **Tratamento seguro de triggers:**
   Bancos de destino (especialmente do WhatsApp Normal) podem conter `triggers` SQLite em `message`, `chat` ou tabelas FTS. O script salva o SQL de todos os triggers existentes em memória, executa `DROP TRIGGER` temporariamente durante as inserções em massa e recria todos exatamente como eram antes da otimização do FTS4 e do `PRAGMA integrity_check`.
6. **Reconstrução e otimização da busca (FTS4):**
   Atualiza `message_ftsv2` e `message_newsletter_fts` com os novos `docid` e tokens `fts_jid` em base36, executando `optimize` e `integrity-check` nas tabelas FTS4.
7. **Mapeamento de pastas `Media/`:**
   Quando `--media-mode auto` detecta Normal ↔ Business, converte automaticamente os caminhos `Media/WhatsApp <Tipo>/` ↔ `Media/WhatsApp Business <Tipo>/` em `message_media`, `message_quoted_media`, `sticker_audio_media` e `media_refs`.

---

## Passo a Passo Completo

> [!CAUTION]
> **Mantenha sempre uma cópia intocada dos arquivos originais** (`.crypt15`, chaves de 64 dígitos e pastas `Media/`) em um local separado antes de executar qualquer comando. Nunca trabalhe diretamente sobre a única cópia.

### Pré-requisitos

- Python **3.10+**
- [`wa-crypt-tools`](https://github.com/ElDavoo/wa-crypt-tools) instalado:

```bash
pip install -r requirements.txt
```

### Passo 1: Ativar a chave de 64 dígitos e fazer backup local

Nos **dois** aplicativos do WhatsApp no Android (origem e destino):

1. Abra **Configurações → Conversas → Backup de conversas → Backup criptografado de ponta a ponta**.
2. Ative e escolha **Usar chave de criptografia de 64 dígitos**.
3. Anote ou salve com segurança a chave hexadecimal de 64 dígitos de cada conta (`<CHAVE_64_HEX_ORIGEM>` e `<CHAVE_64_HEX_DESTINO>`).
4. Toque em **Fazer backup** para gerar um arquivo local atualizado `msgstore.db.crypt15` em cada app.
5. Copie o arquivo `Databases/msgstore.db.crypt15` e a pasta `Media/` de cada aplicativo para pastas separadas no PC (ex.: `backup_source/` e `backup_target/`):
   - **WhatsApp Normal:** `Android/media/com.whatsapp/WhatsApp/`
   - **WhatsApp Business:** `Android/media/com.whatsapp.w4b/WhatsApp Business/`
   - *(Apps clonados como Dual Messenger, Pasta Segura ou Dual Space ficam na respectiva pasta `Android/media/` do perfil secundário.)*

> [!IMPORTANT]
> Guarde uma cópia de segurança intacta de `backup_source/` e `backup_target/` antes de prosseguir.

### Passo 2: Descriptografar os bancos com `wa-crypt-tools`

Execute o `wadecrypt` usando a chave de 64 dígitos correspondente a cada arquivo:

```bash
mkdir -p work

wadecrypt <CHAVE_64_HEX_ORIGEM> backup_source/Databases/msgstore.db.crypt15 work/source.db
wadecrypt <CHAVE_64_HEX_DESTINO> backup_target/Databases/msgstore.db.crypt15 work/target.db
```

*(Opcional)* Inspecione diferenças de schema, triggers e sobreposição de conversas antes do merge:

```bash
python inspect_schemas.py --source work/source.db --target work/target.db --output work/schema_report.txt
```

### Passo 3: Rodar o `merge_whatsapp.py`

Execute a mesclagem:

```bash
python merge_whatsapp.py \
  --source work/source.db \
  --target work/target.db \
  --output work/merged.db \
  --stats-json work/merge_stats.json
```

Opções úteis:

- Adicionar uma tag nas mensagens importadas em dias locais que tiveram atividade nos dois apps:

```bash
python merge_whatsapp.py \
  --source work/source.db \
  --target work/target.db \
  --output work/merged.db \
  --overlap-tag "[OLD] " \
  --timezone-offset -3
```

- Forçar manualmente o modo de mapeamento de mídia (`auto`, `to-business`, `to-normal`, `none`):

```bash
python merge_whatsapp.py \
  --source work/source.db \
  --target work/target.db \
  --output work/merged.db \
  --media-mode to-business
```

Confirme ao final que `PRAGMA integrity_check` e `PRAGMA foreign_key_check` terminaram com `Integrity check: ok`.

### Passo 4: Re-criptografar com `waencrypt --reference`

Re-criptografe `work/merged.db` usando a chave de 64 dígitos do aplicativo de **destino** e o arquivo original `msgstore.db.crypt15` do **destino** no parâmetro `--reference`:

```bash
mkdir -p output

waencrypt --reference backup_target/Databases/msgstore.db.crypt15 \
  <CHAVE_64_HEX_DESTINO> work/merged.db output/msgstore.db.crypt15
```

> [!NOTE]
> O parâmetro `--reference` é obrigatório na prática: ele preserva o cabeçalho protobuf e os metadados de chave esperados pelo app de destino na restauração local.

### Passo 5: Mesclar pastas `Media/` e restaurar offline em Modo Avião

1. **Unifique as pastas `Media/`:**
   - Copie todos os arquivos de `backup_source/Media/` para dentro de `backup_target/Media/` (sem apagar os arquivos já existentes no destino).
   - No cenário **Normal → Business**, coloque cada subpasta na pasta equivalente do Business (`WhatsApp Images` → `WhatsApp Business Images`, `WhatsApp Video` → `WhatsApp Business Video`, `WhatsApp Voice Notes` → `WhatsApp Business Voice Notes`, `WhatsApp Audio` → `WhatsApp Business Audio`, `WhatsApp Documents` → `WhatsApp Business Documents`, `WhatsApp Stickers` → `WhatsApp Business Stickers`, `WhatsApp Animated Gifs` → `WhatsApp Business Animated Gifs`, `WhatsApp Video Notes` → `WhatsApp Business Video Notes`).
   - No cenário **Business → Normal**, faça o caminho inverso (`WhatsApp Business <Tipo>` → `WhatsApp <Tipo>`).
   - Nos cenários **Normal → Normal** ou **Business → Business**, mantenha os nomes das pastas como estão.

2. **Prepare o aparelho antes de abrir o app de destino:**
   > [!WARNING]
   > **Aviso crítico para quem usa dois apps (Normal + Business ou Dual App):** Antes de iniciar a restauração no aplicativo de destino, **desative, limpe os dados ou desinstale o aplicativo secundário** (e remova ou renomeie a pasta `Android/media/` dele no celular). Caso contrário, o WhatsApp Business pode detectar a instalação do outro WhatsApp no aparelho e disparar uma **migração direta automática**, ignorando o seu backup local `.crypt15` mesclado.

3. **Copie os arquivos e restaure offline:**
   - Limpe os dados ou reinstale o WhatsApp de destino (ainda **sem** abri-lo).
   - Coloque `output/msgstore.db.crypt15` na pasta `Databases/` do app de destino (removendo quaisquer outros `msgstore.db.crypt*` antigos dessa pasta) e copie a pasta `Media/` unificada para o mesmo diretório base.
   - Abra o app de destino, conceda permissões de armazenamento/mídia e confirme o número de telefone via SMS/ligação.
   - Para garantir a restauração pelo backup **local** sem interferência de backup na nuvem (Google Drive), ative o **Modo Avião** (desconectando Wi-Fi e dados móveis) na etapa de busca/restauração de backup (ou certifique-se de que não haja backup vinculado no Drive).
   - Quando solicitado, toque em **Restaurar** backup local e informe `<CHAVE_64_HEX_DESTINO>`.
   - Após o carregamento completo das conversas e mídias, desative o Modo Avião.

---

## Referência da Linha de Comando (CLI)

### `merge_whatsapp.py`

| Parâmetro | Obrigatório | Padrão | Descrição |
| :--- | :---: | :--- | :--- |
| `--source` | Sim | — | Caminho do `msgstore.db` de origem descriptografado (aberto em somente leitura) |
| `--target` | Sim | — | Caminho do `msgstore.db` de destino descriptografado (copiado para `--output`) |
| `--output` | Sim | — | Caminho do arquivo `.db` final mesclado |
| `--overlap-tag` | Não | `None` | Prefixo opcional para mensagens/legendas importadas em dias locais sobrepostos (ex.: `"[OLD] "`) |
| `--timezone-offset` | Não | `-3` | Fuso horário UTC em horas para detectar dias sobrepostos |
| `--media-mode` | Não | `auto` | Modo de conversão de caminhos de mídia: `auto`, `to-business`, `to-normal` ou `none` |
| `--stats-json` | Não | `None` | Caminho opcional para salvar estatísticas em JSON |

### `inspect_schemas.py`

| Parâmetro | Obrigatório | Padrão | Descrição |
| :--- | :---: | :--- | :--- |
| `--source` | Sim | — | Caminho do `msgstore.db` de origem descriptografado (somente leitura) |
| `--target` | Sim | — | Caminho do `msgstore.db` de destino descriptografado (somente leitura) |
| `--output` | Não | `None` | Caminho opcional para salvar o relatório em texto (imprime no terminal se omitido) |

---

## Aviso Legal e Licença

- **Mantenha sempre uma cópia intocada dos arquivos originais** antes de executar qualquer alteração. O uso é por sua conta e risco.
- Este projeto é uma ferramenta open-source independente e **não possui vínculo, endosso ou patrocínio da WhatsApp LLC ou da Meta Platforms, Inc.**
- Distribuído sob a [Licença MIT](LICENSE).
- Desenvolvido com assistência de IA (Gemini / Antigravity) e testado em produção em backups reais de Android.
