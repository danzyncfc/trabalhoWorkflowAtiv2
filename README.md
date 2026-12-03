# Orquestração de *Workflows*

## Atividade 002 - *Pipeline* *Apache Airflow*

O objetivo da atividade é projetar um *pipeline* no *Apache Airflow* atender aos objetivos de negócio da **Calango Investimentos**, uma *fintech* de compra e venda de créditos de pequenas bandeiras de cartão de crédito. 

O cenário é que a solução atual é um *MVP* que captura dados de produto via *endpoint* e passa por uma *esteira de dados do tipo medalhão*, que não atende o *overflow* entre 20h e 23h, e o uso de mais *workers* fixos gera desperdícios em horário fora de pico. 

A solução *pipeline* irá acompanhar o processamento e a demanda, coletar os dados da *API*, de *Swagger* https://fakestoreapi.com/docs e armazenar os dados.

## Modelagem e Estrutura

- Usar *TaskFlow API* (*@dag* / *@task*); dependências saem da chamada das funções.
- *XComs* automáticos via *return* (passar apenas dados pequenos entre *tasks*).
- *Python* e *Apache Airflow* para a *DAG*, *Docker* e *Docker Compose* para os *containers*, *CeleryExecutor* com *Redis* para distribuir as tarefas, *PostgreSQL* para armazenar os dados e *Flower* para acompanhar os *workers*.
- *Timezone* ancorado em *America/Sao_Paulo* (use *pendulum*), com *start_date* e *catchup=False*.

## O *Pipeline* e Arquitetura

A *DAG* vai consultar usuários, produtos e carrinhos da *FakeStore API* em paralelo e gravar os dados no *PostgreSQL*. 
O *CeleryExecutor* vai distribuir as tarefas aos *workers*, cuja escala será testada com três *workers* fixos, ajuste manual de cinco para dois e ajuste automático de um a cinco conforme a demanda.

Abaixo, eu gerei com a IA um diagrama que explica a estrutura geral da solução. 

![Arquitetura do Airflow, testes de escala e capturas para o PDF](evidencias/diagrama-airflow-distribuido.svg)


## Estrutura de pastas

- *`dags/`* guarda a definição da *DAG*.
- *`sql/`* guarda a definição das tabelas do *pipeline*.
- *`scripts/`* guarda as rotinas de teste de carga e escala dos *workers*.
- *`evidencias/`* reúne as capturas e os *logs* dos testes.

## `compose.yaml`

Iniciei desenvolvimento o arquivo _compose.yaml_. O *Docker Compose* define os serviços necessários para a primeira execução com três *workers* fixos.

![Configuração inicial do compose.yaml no VS Code](evidencias/Screenshot_2.png)

| Serviço | Função |
| --- | --- |
| `postgres` | Guarda metadados do *Airflow*, resultados do *Celery* e dados do *pipeline* ao criar tabelas |
| `redis` | Mantém fila de tarefas consumidas pelos *workers* |
| `airflow-init` | Prepara o banco de metadados e cria o usuário local de acesso à interface. |
| `airflow-scheduler` | Lê as *DAGs*, verifica dependências e encaminha tarefas prontas ao *Redis* pelo *CeleryExecutor*. |
| `airflow-worker` | Executa tarefas da fila (A configuração inicia 3 *containers*,  executam 1 tarefa por vez) |
| `airflow-webserver` | Exibe *DAGs*, estado das tarefas e *logs* no *Airflow*. |
| `flower` | Exibe os *workers* registrados no *Celery* |

O *PostgreSQL* e o *Redis* passam pelos testes de disponibilidade antes da inicialização. Após `airflow-init` concluir, o *scheduler*, os três *workers*, o servidor web e o *Flower* podem iniciar. O *scheduler* e os *workers* leem a mesma pasta *`dags/`*. Os *workers* recebem tarefas pelo *Redis* e registram resultados do *Celery* no *PostgreSQL*.

Para conferir os *containers*:
```powershell
docker compose up -d
docker compose ps airflow-worker
```
![Três workers em execução na saída do Docker Compose](evidencias/Screenshot_5.png)
 
A interface do *Airflow* roda em `http://localhost:8081` (usuário e senha de laboratório `airflow`). 
O *Flower* fica em `http://localhost:5555`, e deve listar os três *workers* ativos. 

Nesse movimento, houve um conflito na minha máquina com relação à porta 8080. O laboratório lab_01-airflow já usa essa porta. O servidor web da Atividade 002 ficou em Created. Os três workers, o scheduler e o Flower estavam em execução. Então, mudei para a porta 8081. Corrigi o arquivo compose.yml e rodei novamente e deu certo. 

 Depois, fiz a conferência no Flower se os três workers aparecem online. 
 
![Três workers online no Flower](evidencias/flower-tres-workers.png)

## *`sql/init.sql`*

O arquivo define as três tabelas no *schema* *`marketplace`*, separado das tabelas de metadados do *Airflow*.

| Tabela | Campos e finalidade |
| --- | --- |
| *`users`* | *`id`* identifica usuário e encontra seu carrinho. *`username`* identifica a conta. |
| *`products`* | *`id`* identifica produto no carrinho. *`title`* descreve o produto, *`category`* permite agrupar o catálogo e *`price`* guarda o preço como valor decimal. |
| *`carts`* | *`id`* identifica o carrinho, *`user_id`* indica o usuário e *`cart_date`* guarda a data e hora do registro. *`items`* guarda em *JSONB* a lista de produtos e quantidades, com os campos *`productId`* e *`quantity`*. |

Cada tabela usa o *`id`* da [API](https://github.com/keikaavousi/fake-store-api#all-available-routes) como chave primária. 
As referências do carrinho ficam registradas pelos identificadores. Não criei restrições de chave estrangeira ainda. As três tarefas podem gravar em paralelo, em qualquer ordem. 
![Código do init.sql com a definição das três tabelas](evidencias/init-sql.png)


![Criação e listagem das três tabelas do schema marketplace](evidencias/tabelas-marketplace.png)

## *`dags/marketplace_pipeline.py`*

A *DAG* define três tarefas independentes com a *TaskFlow API*: 
- *`load_users`* consulta *`/users`*,
- *`load_products`* consulta *`/products`* e
- *`load_carts`* consulta *`/carts`*.

![Código da DAG com a captura e gravação dos registros](evidencias/dag-marketplace.png)

O *CeleryExecutor* pode distribuí-las aos três *workers* ao mesmo tempo por não haver dependência. 
Cada tarefa seleciona os campos definidos no *`init.sql`* e grava seu lote em uma transação na tabela correspondente do *schema* *`marketplace`*. 
Se o *`id`* já existir, a linha é atualizada. Cada tarefa devolve apenas a quantidade de registros processados pelo *XCom*.
Os disparos são manuais. A *DAG* usa o fuso *`America/Sao_Paulo`*, tem *`catchup=False`* e aceita até cinco execuções ativas. O parâmetro *`capture_delay_seconds`* permite simular capturas mais demoradas no teste de escala.

### Primeira execução com três *workers*

1. A *DAG* aparece pausada na lista do *Airflow*, antes da primeira execução.

   ![A DAG aparece pausada na lista do Airflow, antes da primeira execução.](evidencias/dag-lista-antes.png)

2. O *Graph* mostra as três tarefas independentes, antes do disparo.

   ![O Graph mostra as três tarefas independentes, antes do disparo.](evidencias/dag-graph-antes.png)

3. O terminal confirma a ativação da *DAG* com *`is_paused=False`*.

   ![O terminal confirma a ativação da DAG com is_paused=False.](evidencias/dag-ativacao-terminal.png)

4. O disparo manual com *`capture_delay_seconds=20`* cria a execução no estado *`queued`*.

   ![O disparo manual com capture_delay_seconds=20 cria a execução no estado queued.](evidencias/dag-disparo-terminal.png)

5. O *Graph* após o disparo mantém o desenho das tarefas e atualiza seus estados na grade à esquerda.

   ![O Graph após o disparo mantém o desenho das tarefas e atualiza seus estados na grade à esquerda.](evidencias/dag-graph-apos-disparo.png)

A execução terminou com as três tarefas em *`success`*. Os metadados do *Airflow* registraram o início das três em três *workers* distintos. A consulta ao *PostgreSQL* retornou 10 usuários, 20 produtos e 7 carrinhos.

Na primeira execução manual, a aba *Details* registrou o estado *success* da execução. Na mesma captura, a aba *Graph* mostrou as três tarefas concluídas com sucesso.

![Details e Graph da primeira execução manual concluída](evidencias/dag-primeira-execucao-details-graph.png)

## Simulação de pico: 5 execuções DAG simultâneas

### Escala Manual
Fiz a remoção dos workers antes da etapa de simulação. 
1. **Remoção dos três *workers* da etapa fixa.**
   ```powershell
   docker compose rm --stop --force airflow-worker
   ```
   ![Remoção dos três workers da etapa fixa](evidencias/escala-manual-remocao-3.png)
2. **Subida e conferência de cinco *workers*.**
   ```powershell
   docker compose up -d --no-deps --scale airflow-worker=5 airflow-worker
   docker compose ps airflow-worker
   ```
   ![Cinco workers em execução](evidencias/escala-manual-5-workers.png)
3. **Redução para dois *workers* e conferência dos serviços.**
   ```powershell
   docker compose up -d --no-deps --scale airflow-worker=2 airflow-worker
   docker compose ps
   ```
   ![Dois workers continuam em execução junto aos demais serviços](evidencias/escala-manual-2-workers.png)
A saída mostra dois *workers* em execução. O *scheduler*, o servidor web, o *Flower*, o *PostgreSQL* e o *Redis* continuaram rodando durante a redução.

### Automação de Escala

Criei, com ajuda de IA, o script [autoscale_workers.py](scripts/autoscale_workers.py). 

![Trecho do script que define os limites da escala e consulta a demanda](evidencias/script-escala-automatica.png)

A cada três segundos, o script consulta quantas tarefas da *DAG* *`marketplace_pipeline`* estão aguardando ou em execução. Ele aumenta a quantidade de *workers* conforme a demanda, até o limite de cinco.

![Fluxo previsto da escala automática, da capacidade inicial ao pico e ao retorno](evidencias/diagrama-escala-automatica.svg)

Programei a redução da quantidade de *workers* para começar após 15 segundos sem tarefas pendentes ou execuções abertas neste ambiente do *Airflow*. 
O script pede ao *Celery* que encerre um *worker* por vez e só remove o *container* após ele terminar. Se uma tarefa tiver começado no intervalo, o *worker* espera concluir. Uma única instância do script controla a escala para evitar concorrência.
#### Resultado do teste de escala automática

Disparei cinco execuções da *DAG* a partir de um *worker*, com três tarefas por execução e 20 segundos de espera simulada por tarefa.

Quando o script registrou 14 tarefas aguardando e uma em execução, aumentou a escala de um para cinco *workers*. Durante o pico, o *Flower* mostrou os cinco *workers* com status *Online* e valor *1* na coluna *Active*. Cada um executava uma tarefa naquele momento.

![Terminal registra o aumento de um para cinco workers e Flower mostra cinco tarefas ativas](evidencias/escala-automatica-pico-5-workers.png)

Com a fila vazia e sem tarefas em execução, o script começou a reduzir a escala um *worker* por vez. O *Flower* registrou três *workers* *Online*, todos com *Active* igual a *0*.

![Flower durante a redução, com três workers online sem tarefas ativas](evidencias/escala-automatica-reducao-3-workers.png)

Ao final da redução, o *Flower* mostrou um *worker* *Online* e nenhuma tarefa ativa.

![Flower após o retorno a um worker online, sem tarefas ativas](evidencias/escala-automatica-retorno-1-worker.png)

O terminal registrou a redução de cinco para quatro, três, dois e um *worker*. A mensagem final confirmou as cinco execuções concluídas com sucesso, o pico de cinco *workers* e o retorno a um.

![Terminal com o ciclo completo da escala automática e cinco execuções concluídas com sucesso](evidencias/escala-automatica-resultado-terminal.png)

## Conclusão

Implementei um *pipeline* distribuído no *Apache Airflow* para coletar usuários, produtos e carrinhos da *FakeStore API* em paralelo e gravar os dados no *PostgreSQL*. Validei o processamento com três *workers* fixos e reduzi a capacidade manualmente de cinco para dois *workers* com os demais serviços em execução.

No teste de escala automática, o ambiente começou com um *worker*, chegou a cinco durante o pico de demanda e voltou a um quando a fila ficou vazia e as tarefas terminaram. As cinco execuções da *DAG* foram concluídas com sucesso. O teste demonstrou que a capacidade de processamento acompanhou a demanda e retornou ao mínimo após o pico.

O código, a configuração do ambiente e as evidências integram a entrega e estão disponíveis no repositório público [github.com/danzyncfc/trabalhoWorkflowAtiv2](https://github.com/danzyncfc/trabalhoWorkflowAtiv2).
