import json
import boto3
import os

s3 = boto3.client('s3')
sns = boto3.client('sns')

def lambda_handler(event, context):
    bucket_destino = os.environ['BUCKET_SAIDA']
    topic_arn = os.environ['SNS_TOPIC_ARN']
    
    try:
        bucket_origem = event['Records'][0]['s3']['bucket']['name']
        key = event['Records'][0]['s3']['object']['key']
        
        response = s3.get_object(Bucket=bucket_origem, Key=key)
        conteudo = response['Body'].read().decode('utf-8')
        conteudo_final = conteudo.upper()
        
        s3.put_object(Bucket=bucket_destino, Key=key, Body=conteudo_final)
        
        mensagem = f"Sucesso! O arquivo {key} foi processado e salvo em {bucket_destino}."
        sns.publish(
            TopicArn=topic_arn,
            Message=mensagem,
            Subject="Pipeline AWS: Processamento Concluído"
        )
        
        return {'statusCode': 200, 'body': json.dumps('Processado e Notificado!')}

    except Exception as e:
        print(f"Erro: {e}")
        raise e