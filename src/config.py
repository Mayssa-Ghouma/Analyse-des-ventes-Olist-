import os
from dotenv import load_dotenv
load_dotenv()

BUCKET = os.getenv("BUCKET", "lakehouse")
S3 = {
    "AWS_ENDPOINT_URL": os.getenv("S3_ENDPOINT"),
    "AWS_ACCESS_KEY_ID": os.getenv("AWS_ACCESS_KEY_ID"),
    "AWS_SECRET_ACCESS_KEY": os.getenv("AWS_SECRET_ACCESS_KEY"),
    "AWS_REGION": os.getenv("AWS_REGION", "us-east-1"),
    "AWS_ALLOW_HTTP": "true",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
}
def uri(layer, table):
    return f"s3://{BUCKET}/{layer}/{table}"
