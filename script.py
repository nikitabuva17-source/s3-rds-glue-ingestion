import os
import boto3
import pandas as pd
from sqlalchemy import create_engine
from botocore.exceptions import ClientError


# ===============================
# Load Environment Variables
# ===============================

AWS_REGION = os.environ.get("AWS_REGION")

RDS_HOST = os.environ.get("RDS_HOST")
RDS_USER = os.environ.get("RDS_USER")
RDS_PASSWORD = os.environ.get("RDS_PASSWORD")
RDS_DB = os.environ.get("RDS_DB")

S3_BUCKET = os.environ.get("S3_INPUT_BUCKET")

GLUE_DB = os.environ.get("GLUE_DB")
GLUE_TABLE = os.environ.get("GLUE_TABLE")


# ===============================
# AWS Clients
# ===============================

s3 = boto3.client("s3", region_name=AWS_REGION)
glue = boto3.client("glue", region_name=AWS_REGION)


# ===============================
# RDS Connection
# ===============================

def get_rds_engine():
    url = f"mysql+pymysql://{RDS_USER}:{RDS_PASSWORD}@{RDS_HOST}/{RDS_DB}"
    return create_engine(url)


# ===============================
# Glue Fallback
# ===============================

def send_to_glue(df):

    print("⚠️ Sending data to Glue fallback...")

    try:

        glue.create_table(
            DatabaseName=GLUE_DB,
            TableInput={
                "Name": GLUE_TABLE,
                "StorageDescriptor": {
                    "Columns": [
                        {"Name": col, "Type": "string"}
                        for col in df.columns
                    ],
                    "Location": f"s3://{S3_BUCKET}/glue-fallback/"
                }
            }
        )

        print("✅ Glue table created")

    except ClientError as e:
        print("Glue Error:", e)


# ===============================
# Main Logic
# ===============================

def main():

    print("🚀 Ingestion Started")

    # List files from S3
    response = s3.list_objects_v2(Bucket=S3_BUCKET)

    if "Contents" not in response:
        print("❌ No files in S3 bucket")
        return


    engine = get_rds_engine()


    for obj in response["Contents"]:

        key = obj["Key"]

        if not key.endswith(".csv"):
            continue


        print(f"📄 Processing: {key}")

        try:

            # Download CSV
            s3.download_file(S3_BUCKET, key, "/tmp/data.csv")

            # Read CSV
            df = pd.read_csv("/tmp/data.csv")

            # Insert into RDS
            df.to_sql(
                name="ingestion_table",
                con=engine,
                if_exists="append",
                index=False
            )

            print("✅ Inserted into RDS")

        except Exception as e:

            print("❌ RDS Failed:", e)

            # Fallback
            send_to_glue(df)


# ===============================
# Run
# ===============================

if __name__ == "__main__":
    main()
