import boto3
from botocore.config import Config
from config import S3, BUCKET

s3 = boto3.client(
    "s3",
    endpoint_url=S3["AWS_ENDPOINT_URL"],
    aws_access_key_id=S3["AWS_ACCESS_KEY_ID"],
    aws_secret_access_key=S3["AWS_SECRET_ACCESS_KEY"],
    region_name=S3["AWS_REGION"],
    config=Config(s3={"addressing_style": "path"}),
)
existing = [b["Name"] for b in s3.list_buckets()["Buckets"]]
if BUCKET not in existing:
    s3.create_bucket(Bucket=BUCKET)
    print(f"Bucket '{BUCKET}' créé")
else:
    print(f"Bucket '{BUCKET}' existe déjà")
