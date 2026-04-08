# Serverless File Processing Pipeline — Arquitetura Event-Driven na AWS com Lambda, S3 e SNS

[![Python 3.12+](https://img.shields.io/badge/Python-3.12+-blue.svg)](https://www.python.org/)
[![AWS Lambda](https://img.shields.io/badge/AWS-Lambda-orange.svg)](https://aws.amazon.com/lambda/)
[![AWS S3](https://img.shields.io/badge/AWS-S3-green.svg)](https://aws.amazon.com/s3/)
[![AWS SNS](https://img.shields.io/badge/AWS-SNS-yellow.svg)](https://aws.amazon.com/sns/)

> Pipeline serverless orientado a eventos que automatiza o ciclo de vida de arquivos `.txt` — da ingestão no S3 até a transformação via Lambda e notificação por e-mail via SNS — eliminando infraestrutura persistente com custo variável e escala automática.

---

## Diferencial de Engenharia

### Inicialização de Clientes Boto3 fora do `lambda_handler` (Warm Start Optimization)

```python
# Fora do handler — executado apenas no cold start
s3  = boto3.client('s3')
sns = boto3.client('sns')

def lambda_handler(event, context):
    # Clientes já instanciados reutilizam a conexão TCP existente
    ...
```

A inicialização de clientes AWS via `boto3.client()` envolve resolução de credenciais (IAM role da execution environment), handshake TLS e alocação de connection pool. Quando instanciados **dentro** do `lambda_handler`, esse overhead ocorre a cada invocação — incluindo invocações em containers já aquecidos (warm starts).

Ao posicioná-los no escopo do módulo, o Python os inicializa uma única vez durante o **cold start** do container. Em warm starts subsequentes — que no Lambda reutilizam o mesmo processo Python — os clientes já existem na memória do processo, eliminando o overhead de reconexão. Para pipelines com alto volume de eventos S3 (ex: burst de uploads), a diferença acumulada é mensurável: tipicamente 50–200ms por invocação dependendo da região e do serviço.

### Configuração Externalizada via Variáveis de Ambiente

`BUCKET_SAIDA` e `SNS_TOPIC_ARN` são injetados em runtime via environment variables, não hardcoded. Isso permite:
- Deploy do mesmo pacote de código em múltiplos ambientes (`dev`/`staging`/`prod`) apenas trocando as variáveis na configuração da Lambda.
- ARNs e nomes de bucket fora do código-fonte — evitando exposição acidental em repositórios públicos.
- Compatibilidade com ferramentas de IaC (Terraform, SAM, CDK) que gerenciam variáveis por ambiente.

---

## Stack Tecnológica

| Serviço / Tecnologia | Justificativa Técnica |
|---|---|
| **AWS Lambda (Python 3.12+)** | Execução stateless e isolada por invocação; faturamento por 1ms de execução; escala automática de 0 a 1000 execuções concorrentes sem provisionamento |
| **Amazon S3** | Armazenamento de objetos com durabilidade 99.999999999% (11 noves); evento `s3:ObjectCreated:*` como gatilho nativo sem polling — push-based, latência < 1s |
| **AWS Lambda Trigger (S3 Event Notification)** | Acoplamento assíncrono entre ingestão e processamento — o S3 entrega o evento JSON com metadados do objeto sem necessidade de queue intermediária para este caso de uso |
| **Amazon SNS (Standard Topic)** | Pub/Sub gerenciado para fan-out de notificações; protocolo Email-JSON para assinatura de endereços; entrega assíncrona sem impacto na latência da Lambda |
| **AWS IAM (Execution Role)** | Princípio de least privilege: permissões `s3:GetObject` (bucket entrada), `s3:PutObject` (bucket saída), `sns:Publish` (tópico específico) — escopo mínimo por recurso ARN |
| **Amazon CloudWatch Logs** | Log group `/aws/lambda/<function-name>` gerado automaticamente; `print()` no Python mapeia para `stdout` → CloudWatch sem configuração adicional; base para alertas e métricas customizadas |
| **Boto3** | SDK oficial AWS para Python; inicialização fora do handler para reaproveitamento de connection pool em warm starts |

---

## Arquitetura & Fluxo de Dados

```
┌─────────────┐   upload .txt    ┌───────────────────┐
│  Client /   │ ───────────────► │   S3 Bucket       │
│  Sistema    │                  │   (Entrada)       │
└─────────────┘                  └─────────┬─────────┘
                                           │
                              s3:ObjectCreated:* event
                              (JSON com bucket + key)
                                           │
                                           ▼
                                 ┌─────────────────────┐
                                 │    AWS Lambda       │
                                 │  lambda_handler()   │
                                 │                     │
                                 │  1. Extrai bucket   │
                                 │     e key do evento │
                                 │                     │
                                 │  2. s3.get_object() │
                                 │     lê o arquivo    │
                                 │                     │
                                 │  3. .upper()        │
                                 │     transforma      │
                                 │                     │
                                 │  4. s3.put_object() │
                                 │     → BUCKET_SAIDA  │
                                 │                     │
                                 │  5. sns.publish()   │
                                 │     → SNS_TOPIC_ARN │
                                 └──────┬──────────────┘
                                        │           │
                              ┌─────────┘           └──────────┐
                              ▼                                 ▼
                   ┌──────────────────┐            ┌───────────────────┐
                   │  S3 Bucket       │            │   Amazon SNS      │
                   │  (Saída)         │            │   → E-mail        │
                   │  arquivo.txt     │            │   assinante       │
                   │  (UPPERCASE)     │            └───────────────────┘
                   └──────────────────┘
                              │
                   ┌──────────▼──────────┐
                   │  CloudWatch Logs    │
                   │  (stdout + errors)  │
                   └─────────────────────┘
```

**Fluxo de exceção:** Qualquer `Exception` não tratada dentro do `try/except` é re-lançada via `raise e`, o que sinaliza falha ao Lambda runtime. O Lambda registra o erro no CloudWatch e, dependendo da configuração da trigger, pode tentar reprocessar o evento (até 2 retries por padrão para invocações assíncronas via S3).

---

## Guia de Setup

### Pré-requisitos

- AWS CLI configurado (`aws configure`) com credenciais de usuário IAM com permissões de administrador ou escopo mínimo para Lambda, S3, SNS e IAM.
- Python 3.12+ para desenvolvimento e testes locais.
- Boto3 instalado localmente para mocks de teste.

### 1. Infraestrutura AWS

```bash
# Criar buckets S3
aws s3 mb s3://meu-bucket-entrada --region us-east-1
aws s3 mb s3://meu-bucket-saida  --region us-east-1

# Criar tópico SNS e capturar o ARN retornado
aws sns create-topic --name pipeline-notificacoes

# Assinar e-mail ao tópico (substituir pelo e-mail real)
aws sns subscribe \
  --topic-arn arn:aws:sns:us-east-1:ACCOUNT_ID:pipeline-notificacoes \
  --protocol email \
  --notification-endpoint seu@email.com
# Confirmar a assinatura pelo e-mail recebido antes de prosseguir
```

### 2. IAM Execution Role

```bash
# Criar a role com trust policy para Lambda
aws iam create-role \
  --role-name lambda-pipeline-role \
  --assume-role-policy-document '{
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Allow",
      "Principal": { "Service": "lambda.amazonaws.com" },
      "Action": "sts:AssumeRole"
    }]
  }'

# Anexar política gerenciada para CloudWatch Logs
aws iam attach-role-policy \
  --role-name lambda-pipeline-role \
  --policy-arn arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole

# Criar e anexar política customizada de least privilege
aws iam put-role-policy \
  --role-name lambda-pipeline-role \
  --policy-name pipeline-s3-sns-policy \
  --policy-document '{
    "Version": "2012-10-17",
    "Statement": [
      {
        "Effect": "Allow",
        "Action": "s3:GetObject",
        "Resource": "arn:aws:s3:::meu-bucket-entrada/*"
      },
      {
        "Effect": "Allow",
        "Action": "s3:PutObject",
        "Resource": "arn:aws:s3:::meu-bucket-saida/*"
      },
      {
        "Effect": "Allow",
        "Action": "sns:Publish",
        "Resource": "arn:aws:sns:us-east-1:ACCOUNT_ID:pipeline-notificacoes"
      }
    ]
  }'
```

### 3. Deploy da Lambda

```bash
# Empacotar o código
zip function.zip lambda_function.py

# Criar a função
aws lambda create-function \
  --function-name pipeline-processamento \
  --runtime python3.12 \
  --handler lambda_function.lambda_handler \
  --role arn:aws:iam::ACCOUNT_ID:role/lambda-pipeline-role \
  --zip-file fileb://function.zip \
  --timeout 30 \
  --memory-size 128 \
  --environment Variables="{
    BUCKET_SAIDA=meu-bucket-saida,
    SNS_TOPIC_ARN=arn:aws:sns:us-east-1:ACCOUNT_ID:pipeline-notificacoes
  }"

# Autorizar o S3 a invocar a Lambda
aws lambda add-permission \
  --function-name pipeline-processamento \
  --statement-id s3-trigger \
  --action lambda:InvokeFunction \
  --principal s3.amazonaws.com \
  --source-arn arn:aws:s3:::meu-bucket-entrada

# Configurar a trigger S3
aws s3api put-bucket-notification-configuration \
  --bucket meu-bucket-entrada \
  --notification-configuration '{
    "LambdaFunctionConfigurations": [{
      "LambdaFunctionArn": "arn:aws:lambda:us-east-1:ACCOUNT_ID:function:pipeline-processamento",
      "Events": ["s3:ObjectCreated:*"]
    }]
  }'
```

### 4. Teste End-to-End

```bash
# Upload de arquivo de teste
echo "conteudo de teste em minúsculas" > teste.txt
aws s3 cp teste.txt s3://meu-bucket-entrada/

# Verificar saída (aguardar ~5s para propagação)
aws s3 cp s3://meu-bucket-saida/teste.txt - 
# Saída esperada: CONTEUDO DE TESTE EM MINUSCULAS

# Verificar logs de execução
aws logs tail /aws/lambda/pipeline-processamento --follow
```

---

## Análise de Trade-offs

### S3 Event Notification direta vs. SQS como buffer intermediário

A arquitetura atual usa entrega **direta** S3 → Lambda. Essa escolha é válida para o escopo atual, mas tem uma limitação operacional crítica: S3 Event Notifications para Lambda são **assíncronas** com no máximo 2 retries automáticos. Se a Lambda falhar nas 3 tentativas, o evento é **descartado silenciosamente** — não há dead-letter queue (DLQ) por padrão.

Para workloads de produção com arquivos críticos, a arquitetura robusta é S3 → SQS → Lambda:
- SQS retém a mensagem por até 14 dias se não confirmada (`VisibilityTimeout`).
- Lambda processa em batch configurável (`BatchSize`).
- DLQ no SQS captura mensagens após `maxReceiveCount` falhas — auditável.

O trade-off é custo e complexidade adicionais de ~$0.40/milhão de mensagens SQS + configuração da event source mapping. Para volume baixo e dados não-críticos, direto é aceitável.

### Lambda Timeout de 30s vs. processamento de arquivos grandes

O handler lê o arquivo inteiro em memória (`response['Body'].read()`). Para arquivos de texto grandes (> alguns MB), essa abordagem tem dois problemas: (1) consumo de memória proporcional ao tamanho do arquivo, e (2) tempo de processamento crescente. Com timeout de 30s e memória de 128MB, o limite prático é ~50–80MB dependendo do overhead do runtime Python. Para arquivos maiores, a alternativa é processar o S3 object como stream via `StreamingBody` com `iter_lines()`, ou delegar a processamentos paralelos via Step Functions.

### SNS Standard vs. FIFO para notificações

SNS Standard (usado aqui) oferece entrega **at-least-once** sem garantia de ordem. Para notificações de resultado de pipeline, isso é geralmente aceitável — receber dois e-mails para o mesmo arquivo é incomum e inofensivo. SNS FIFO seria necessário apenas se a ordenação temporal das notificações fosse um requisito de negócio, o que adiciona a restrição de só poder ser assinado por SQS FIFO (sem suporte a e-mail direto).